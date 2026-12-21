using System.Diagnostics;
using System.Globalization;
using G3.Core.Models;
using G3.Historian.Oee;
using G3.Historian.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace G3.Tests;

public sealed class HistorianTests
{
    private readonly ITestOutputHelper _output;

    public HistorianTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public async Task ContinuousAggregateHandlesLateStoreAndForwardArrivalsAndDeduplicatesIdempotently()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-hist-late-{Guid.NewGuid():N}.db");
        try
        {
            await using var repo = new SqliteHistorianRepository(dbPath, NullLogger<SqliteHistorianRepository>.Instance);
            await repo.InitializeAsync();

            const string tag = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms";
            var baseMin = new DateTimeOffset(2026, 12, 21, 10, 0, 0, TimeSpan.Zero);

            // 1. Live sample arrives at 10:10:30
            await repo.WriteSamplesAsync(
            [
                new Sample { TagPath = tag, Value = 4.0, Quality = SampleQuality.Good, SourceTimestamp = baseMin.AddMinutes(10).AddSeconds(30), ServerTimestamp = baseMin.AddMinutes(10).AddSeconds(30), Seq = 100 }
            ]);

            // 2. Late historical samples arrive out of order (from store-and-forward) for 10:00 AND 10:10 + a duplicate of seq 100!
            var inserted = await repo.WriteSamplesAsync(
            [
                new Sample { TagPath = tag, Value = 2.0, Quality = SampleQuality.Good, SourceTimestamp = baseMin.AddSeconds(10), ServerTimestamp = baseMin.AddMinutes(11), Seq = 1, IsHistorical = true },
                new Sample { TagPath = tag, Value = 6.0, Quality = SampleQuality.Good, SourceTimestamp = baseMin.AddSeconds(40), ServerTimestamp = baseMin.AddMinutes(11), Seq = 2, IsHistorical = true },
                new Sample { TagPath = tag, Value = 8.0, Quality = SampleQuality.Good, SourceTimestamp = baseMin.AddMinutes(10).AddSeconds(10), ServerTimestamp = baseMin.AddMinutes(11), Seq = 99, IsHistorical = true },
                // Duplicate of seq 100 -> MUST be ignored idempotently
                new Sample { TagPath = tag, Value = 4.0, Quality = SampleQuality.Good, SourceTimestamp = baseMin.AddMinutes(10).AddSeconds(30), ServerTimestamp = baseMin.AddMinutes(11), Seq = 100, IsHistorical = true }
            ]);

            Assert.Equal(3, inserted);

            var buckets = await repo.QueryAggregatedSamplesAsync(tag, baseMin, baseMin.AddMinutes(15), AggregateFunction.Avg, TimeSpan.FromMinutes(1));
            Assert.Equal(2, buckets.Count);

            // Bucket 10:00 -> [2.0, 6.0]: avg=4.0, min=2.0, max=6.0, last=6.0, count=2
            Assert.Equal(baseMin, buckets[0].BucketUtc);
            Assert.Equal(4.0, buckets[0].Avg, precision: 4);
            Assert.Equal(2.0, buckets[0].Min, precision: 4);
            Assert.Equal(6.0, buckets[0].Max, precision: 4);
            Assert.Equal(6.0, buckets[0].Last, precision: 4);
            Assert.Equal(2, buckets[0].SampleCount);

            // Bucket 10:10 -> [8.0 @ :10, 4.0 @ :30]: avg=6.0, min=4.0, max=8.0, last=4.0 (chronologically latest!), count=2 (duplicate ignored)
            Assert.Equal(baseMin.AddMinutes(10), buckets[1].BucketUtc);
            Assert.Equal(6.0, buckets[1].Avg, precision: 4);
            Assert.Equal(4.0, buckets[1].Last, precision: 4);
            Assert.Equal(2, buckets[1].SampleCount);
        }
        finally
        {
            CleanupSqliteFiles(dbPath);
        }
    }

    [Fact]
    public void ColumnarChunkCompressorRoundTripsLosslesslyWithHighCompressionRatio()
    {
        const int count = 10_000;
        var rng = new Random(42);
        var points = new RawTimeSeriesPoint[count];
        var t0 = new DateTimeOffset(2026, 12, 21, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();

        for (var i = 0; i < count; i++)
        {
            var val = Math.Round(45.0 + (i * 0.001) + ((rng.NextDouble() - 0.5) * 0.2), 2);
            points[i] = new RawTimeSeriesPoint(t0 + (i * 1000L), i + 1, val, 0);
        }

        var compressed = ColumnarChunkCompressor.Compress(points);
        var decompressed = ColumnarChunkCompressor.Decompress(compressed);

        Assert.Equal(points.Length, decompressed.Count);
        for (var i = 0; i < count; i++)
        {
            Assert.Equal(points[i], decompressed[i]);
        }

        var rawBytes = (double)count * ColumnarChunkCompressor.RawPointBytes;
        var ratio = rawBytes / compressed.Length;
        _output.WriteLine($"Columnar compression: raw={rawBytes:N0} B -> compressed={compressed.Length:N0} B ({ratio:F1}x)");
        Assert.True(ratio > 3.0, $"Expected compression ratio > 3x, got {ratio:F2}x.");
    }

    [Fact]
    public async Task OneDayQueryAtOneMinuteResolutionFor500TagsCompletesUnder500Ms()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-hist-500tag-day-{Guid.NewGuid():N}.db");
        try
        {
            await using var repo = new SqliteHistorianRepository(dbPath, NullLogger<SqliteHistorianRepository>.Instance);
            await repo.InitializeAsync();

            const int tagCount = 500;
            const int minutesPerDay = 1440;
            var dayStart = new DateTimeOffset(2026, 12, 21, 0, 0, 0, TimeSpan.Zero);
            var dayEnd = dayStart.AddDays(1);
            var tags = Enumerable.Range(0, tagCount)
                .Select(i => $"acme/laguna/moldeo/linea1/cell_{i / 50:D2}/tag_{i:D3}")
                .ToList();

            var rows = new List<(string, long, double, double, double, long, double, long)>(tagCount * minutesPerDay);
            for (var m = 0; m < minutesPerDay; m++)
            {
                var bMs = dayStart.AddMinutes(m).ToUnixTimeMilliseconds();
                for (var t = 0; t < tagCount; t++)
                {
                    var v = 30.0 + (t % 25);
                    rows.Add((tags[t], bMs, v * 60.0, v - 0.5, v + 0.5, bMs + 59_000, v, 60));
                }
            }

            await repo.BulkInsertMinuteAggregatesAsync(rows);

            // Warm-up + measured 1-day query over all 500 tags at 1-minute resolution (720,000 buckets!)
            _ = await repo.QueryManyTagsAggregatedAsync(tags, dayStart, dayEnd, AggregateFunction.Avg, TimeSpan.FromMinutes(1));

            var sw = Stopwatch.StartNew();
            var result = await repo.QueryManyTagsAggregatedAsync(tags, dayStart, dayEnd, AggregateFunction.Avg, TimeSpan.FromMinutes(1));
            sw.Stop();

            Assert.Equal(tagCount, result.Count);
            Assert.Equal(tagCount * minutesPerDay, result.Values.Sum(v => v.Count));
            _output.WriteLine($"1-day x 500-tag x 1m continuous-aggregate query: {sw.Elapsed.TotalMilliseconds:F1} ms ({result.Values.Sum(v => v.Count):N0} buckets)");
            Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Expected < 500 ms, took {sw.Elapsed.TotalMilliseconds:F1} ms.");
        }
        finally
        {
            CleanupSqliteFiles(dbPath);
        }
    }

    private static void CleanupSqliteFiles(string dbPath)
    {
        foreach (var p in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
        {
            try { if (File.Exists(p)) { File.Delete(p); } } catch { }
        }
    }
}
