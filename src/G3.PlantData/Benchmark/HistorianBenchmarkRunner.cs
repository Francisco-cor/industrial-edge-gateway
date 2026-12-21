using System.Diagnostics;
using System.Globalization;
using G3.Historian.Oee;
using G3.Historian.Storage;
using Microsoft.Extensions.Logging.Abstractions;

namespace G3.PlantData.Benchmark;

/// <summary>
/// Reproducible F3 Historian benchmark measuring:
/// 1) 1-day query at 1-minute resolution for 500 tags (720,000 continuous-aggregate buckets) &lt; 500 ms.
/// 2) Columnar compression ratio projected to MB/day per 1,000 tags at 1 Hz (before vs after).
/// </summary>
internal static class HistorianBenchmarkRunner
{
    public static async Task<int> RunAsync()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-f3-historian-bench-{Guid.NewGuid():N}.db");
        try
        {
            await using var repo = new SqliteHistorianRepository(dbPath, NullLogger<SqliteHistorianRepository>.Instance);
            await repo.InitializeAsync();

            // 1. Seed 500 tags x 1,440 1-minute buckets = 720,000 continuous-aggregate rows (1 full day)
            const int queryTags = 500;
            const int minutesPerDay = 1440;
            var dayStart = new DateTimeOffset(2026, 12, 21, 0, 0, 0, TimeSpan.Zero);
            var dayEnd = dayStart.AddDays(1);
            var tagPaths = Enumerable.Range(0, queryTags)
                .Select(i => $"acme/laguna/moldeo/linea1/cell_{i / 50:D2}/tag_{i:D3}")
                .ToList();

            var seedSw = Stopwatch.StartNew();
            var rows = new List<(string, long, double, double, double, long, double, long)>(queryTags * minutesPerDay);
            for (var m = 0; m < minutesPerDay; m++)
            {
                var bucketMs = dayStart.AddMinutes(m).ToUnixTimeMilliseconds();
                for (var t = 0; t < queryTags; t++)
                {
                    var avg = 40.0 + (t % 20) + Math.Sin(m * 0.05) * 2.5;
                    rows.Add((tagPaths[t], bucketMs, avg * 60.0, avg - 0.5, avg + 0.5, bucketMs + 59_000, avg, 60));
                }
            }

            await repo.BulkInsertMinuteAggregatesAsync(rows);
            seedSw.Stop();

            // Warm-up + 5 timed 1-day x 500-tag queries at 1m resolution
            _ = await repo.QueryManyTagsAggregatedAsync(tagPaths, dayStart, dayEnd, AggregateFunction.Avg, TimeSpan.FromMinutes(1));
            var queryTimesMs = new double[5];
            var totalBucketsReturned = 0;

            for (var run = 0; run < queryTimesMs.Length; run++)
            {
                var sw = Stopwatch.StartNew();
                var result = await repo.QueryManyTagsAggregatedAsync(tagPaths, dayStart, dayEnd, AggregateFunction.Avg, TimeSpan.FromMinutes(1));
                sw.Stop();
                queryTimesMs[run] = sw.Elapsed.TotalMilliseconds;
                totalBucketsReturned = result.Values.Sum(v => v.Count);
            }

            Array.Sort(queryTimesMs);
            var medianQueryMs = queryTimesMs[queryTimesMs.Length / 2];

            // 2. Measure columnar compression on realistic 1 Hz telemetry across 1,000 tags (10-minute chunks -> projected to 24h)
            const int compTags = 1000;
            const int secondsMeasured = 600; // 10 minutes x 1,000 tags = 600,000 realistic 1 Hz points
            const double dayScaleFactor = 86_400.0 / secondsMeasured;

            var rng = new Random(42);
            long rawPointsBytesTotal = 0;
            long rawRowPayloadBytesTotal = 0;
            long compressedBytesTotal = 0;
            var t0Ms = dayStart.ToUnixTimeMilliseconds();

            for (var t = 0; t < compTags; t++)
            {
                var pts = new RawTimeSeriesPoint[secondsMeasured];
                var baseVal = 20.0 + (t % 80);
                var val = baseVal;
                for (var s = 0; s < secondsMeasured; s++)
                {
                    // Realistic industrial mix: 40% counters/step values, 60% noisy analog sensors (2 decimal precision)
                    if (t % 5 < 2)
                    {
                        val = Math.Floor(s / 6.0); // part counter
                    }
                    else
                    {
                        val = Math.Round(baseVal + (s * 0.0005) + ((rng.NextDouble() - 0.5) * 0.15), 2);
                    }

                    pts[s] = new RawTimeSeriesPoint(t0Ms + (s * 1000L), s + 1, val, 0);
                }

                var compressed = ColumnarChunkCompressor.Compress(pts);
                rawPointsBytesTotal += (long)secondsMeasured * ColumnarChunkCompressor.RawPointBytes;
                // Uncompressed PostgreSQL/Timescale heap row with tuple header + tag_path + timestamps + indexes ≈ 112 B/row
                rawRowPayloadBytesTotal += (long)secondsMeasured * 112L;
                compressedBytesTotal += compressed.Length;
            }

            var rawBinaryMbPerDay = (rawPointsBytesTotal * dayScaleFactor) / (1024.0 * 1024.0);
            var rawHeapMbPerDay = (rawRowPayloadBytesTotal * dayScaleFactor) / (1024.0 * 1024.0);
            var compMbPerDay = (compressedBytesTotal * dayScaleFactor) / (1024.0 * 1024.0);
            var ratioVsBinary = rawBinaryMbPerDay / compMbPerDay;
            var ratioVsHeap = rawHeapMbPerDay / compMbPerDay;

            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"[G3 F3 Historian Benchmark]"));
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"1-Day x 500-Tag x 1m Seed   : {rows.Count:N0} rows in {seedSw.Elapsed.TotalMilliseconds:F0} ms"));
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"1-Day x 500-Tag x 1m Query  : median={medianQueryMs:F1} ms (min={queryTimesMs[0]:F1} ms, max={queryTimesMs[^1]:F1} ms), buckets={totalBucketsReturned:N0}"));
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"Compression (1000 tags/day) : rawHeap={rawHeapMbPerDay:F1} MiB/day, rawBinary={rawBinaryMbPerDay:F1} MiB/day -> compressed={compMbPerDay:F1} MiB/day ({ratioVsBinary:F1}x vs binary, {ratioVsHeap:F1}x vs SQL heap)"));

            return medianQueryMs < 500.0 ? 0 : 1;
        }
        finally
        {
            foreach (var p in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
            {
                try { if (File.Exists(p)) { File.Delete(p); } } catch { }
            }
        }
    }
}
