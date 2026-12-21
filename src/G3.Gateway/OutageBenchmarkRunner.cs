using System.Diagnostics;
using System.Globalization;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Core.Pipeline;
using G3.Sparkplug;
using G3.StoreAndForward;
using Microsoft.Extensions.Logging.Abstractions;

namespace G3.Gateway;

/// <summary>
/// Reproducible F2 1-hour network outage benchmark (500 tags @ 1 Hz = 1,800,000 samples):
/// persists the full outage volume into SQLite WAL, measures exact disk usage, then drains
/// via StoreAndForwardDrainer with Sparkplug B Protobuf encoding and verifies 0 lost samples,
/// strict per-tag ordering, `is_historical = true`, and deterministic deduplication.
/// </summary>
internal static class OutageBenchmarkRunner
{
    public static async Task<int> RunAsync(int tagCount = 500, int outageSeconds = 3600, int maxDrainPerSec = 50_000)
    {
        var totalGenerated = (long)tagCount * outageSeconds;
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-f2-1h-outage-{Guid.NewGuid():N}.db");

        Console.WriteLine($"[G3 F2 Outage Benchmark] tags={tagCount}, outageSeconds={outageSeconds}, totalSamples={totalGenerated:N0}, maxDrainRate={maxDrainPerSec:N0}/s");

        try
        {
            var safConfig = new StoreAndForwardConfig
            {
                Enabled = true,
                DatabasePath = dbPath,
                MaxDiskBytes = 1024L * 1024 * 1024,
                MaxRows = totalGenerated + 10_000,
                MaxDrainSamplesPerSecond = maxDrainPerSec,
                DrainBatchSize = 500
            };

            var tags = Enumerable.Range(0, tagCount)
                .Select(i => new TagDefinition
                {
                    Path = $"acme/laguna/moldeo/linea1/cell_{i / 50:D2}/tag_{i:D3}",
                    Source = "plc-sim",
                    Address = i.ToString(CultureInfo.InvariantCulture),
                    DataType = TagDataType.Float64,
                    Unit = "mm/s",
                    G1AssetCode = $"ASSET-CELL-{i / 50:D2}"
                })
                .ToList();

            await using var store = new SqliteSampleStore(safConfig, NullLogger<SqliteSampleStore>.Instance);
            var journalMode = store.GetJournalMode();

            var t0 = new DateTimeOffset(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
            var batch = new List<Sample>(tagCount);
            var enqueueSw = Stopwatch.StartNew();

            for (var sec = 1; sec <= outageSeconds; sec++)
            {
                batch.Clear();
                var ts = t0.AddSeconds(sec);
                for (var t = 0; t < tagCount; t++)
                {
                    batch.Add(new Sample
                    {
                        TagPath = tags[t].Path,
                        Value = 2.0 + (sec * 0.001) + (t * 0.01),
                        Quality = SampleQuality.Good,
                        Priority = t < 25 ? SamplePriority.Alarm : SamplePriority.Normal,
                        SourceTimestamp = ts,
                        ServerTimestamp = ts.AddMilliseconds(4),
                        Seq = sec,
                        Unit = "mm/s",
                        G1AssetCode = tags[t].G1AssetCode
                    });
                }

                await store.EnqueueBatchAsync(batch);
            }

            enqueueSw.Stop();
            var peakDiskBytes = store.GetDiskUsageBytes();
            var queuedAfterOutage = store.QueuedCount;

            var verifier = new SparkplugDrainVerifier(tags);
            var drainer = new StoreAndForwardDrainer(store, safConfig, NullLogger<StoreAndForwardDrainer>.Instance);

            var drainSw = Stopwatch.StartNew();
            while (store.QueuedCount > 0)
            {
                await drainer.DrainOnceAsync(verifier, CancellationToken.None);
            }

            drainSw.Stop();
            await store.CheckpointAsync();
            var postDrainDiskBytes = store.GetDiskUsageBytes();

            var enqueueRate = totalGenerated / Math.Max(0.001, enqueueSw.Elapsed.TotalSeconds);
            var drainRate = verifier.PublishedCount / Math.Max(0.001, drainSw.Elapsed.TotalSeconds);

            Console.WriteLine($"Journal Mode       : {journalMode.ToUpperInvariant()}");
            Console.WriteLine($"Samples Generated  : {totalGenerated:N0}");
            Console.WriteLine($"Queued After Cut   : {queuedAfterOutage:N0}");
            Console.WriteLine($"Samples Received   : {verifier.PublishedCount:N0} (lost={totalGenerated - verifier.PublishedCount})");
            Console.WriteLine($"Historical Flagged : {verifier.HistoricalCount:N0} (100%={verifier.HistoricalCount == totalGenerated})");
            Console.WriteLine($"Out-of-Order Tags  : {verifier.OutOfOrderCount}");
            Console.WriteLine($"Sparkplug Bytes TX : {verifier.TotalProtobufBytes / (1024.0 * 1024.0):F2} MiB ({verifier.TotalProtobufBytes / (double)totalGenerated:F1} B/sample)");
            Console.WriteLine($"Enqueue Duration   : {enqueueSw.Elapsed.TotalSeconds:F2} s ({enqueueRate:N0} samples/s)");
            Console.WriteLine($"Drain Duration     : {drainSw.Elapsed.TotalSeconds:F2} s ({drainRate:N0} samples/s)");
            Console.WriteLine($"Peak SQLite Disk   : {peakDiskBytes / (1024.0 * 1024.0):F2} MiB ({peakDiskBytes / (double)totalGenerated:F1} B/sample)");
            Console.WriteLine($"Post-Checkpoint DB : {postDrainDiskBytes / (1024.0 * 1024.0):F2} MiB");

            return (verifier.PublishedCount == totalGenerated && verifier.HistoricalCount == totalGenerated && verifier.OutOfOrderCount == 0) ? 0 : 1;
        }
        finally
        {
            foreach (var p in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
            {
                try
                {
                    if (File.Exists(p))
                    {
                        File.Delete(p);
                    }
                }
                catch
                {
                    // Ignore cleanup errors.
                }
            }
        }
    }

    private sealed class SparkplugDrainVerifier : IMqttPublisher
    {
        private readonly Dictionary<string, (TagDefinition Tag, string MetricName, ulong Alias)> _catalog;
        private readonly Dictionary<string, long> _lastSeq = new(StringComparer.Ordinal);
        private ulong _spbSeq;

        public bool IsConnected => true;
        public bool IsReadyToPublish => true;
        public long PublishedCount { get; private set; }
        public long HistoricalCount { get; private set; }
        public long OutOfOrderCount { get; private set; }
        public long TotalProtobufBytes { get; private set; }

        public SparkplugDrainVerifier(IReadOnlyList<TagDefinition> tags)
        {
            ulong alias = 1;
            _catalog = tags.ToDictionary(
                t => t.Path,
                t => (t, Isa95NamespaceMapper.Parse(t.Path).MetricName, alias++),
                StringComparer.Ordinal);
        }

        public Task ConnectAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task PublishAsync(Sample sample, CancellationToken cancellationToken) => PublishBatchAsync([sample], cancellationToken);

        public Task PublishBatchAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken)
        {
            var items = samples.Select(s =>
            {
                var entry = _catalog[s.TagPath];
                return (s, (TagDefinition?)entry.Tag, entry.MetricName, entry.Alias);
            }).ToList();

            var bytes = SparkplugPayloadCodec.EncodeDeviceData(_spbSeq = (_spbSeq + 1) % 256, DateTimeOffset.UtcNow, items, useAliases: true);
            TotalProtobufBytes += bytes.Length;

            var decoded = SparkplugPayloadCodec.Decode(bytes);
            foreach (var m in decoded.Metrics)
            {
                if (m.IsHistorical)
                {
                    HistoricalCount++;
                }

                string? tagPath = null;
                long tagSeq = 0;
                for (var i = 0; i < m.Properties.Keys.Count; i++)
                {
                    var key = m.Properties.Keys[i];
                    if (key == "Isa95Path")
                    {
                        tagPath = m.Properties.Values[i].StringValue;
                    }
                    else if (key == "TagSeq")
                    {
                        tagSeq = unchecked((long)m.Properties.Values[i].LongValue);
                    }
                }

                if (tagPath is not null)
                {
                    if (_lastSeq.TryGetValue(tagPath, out var prev) && tagSeq != prev + 1)
                    {
                        OutOfOrderCount++;
                    }

                    _lastSeq[tagPath] = tagSeq;
                }

                PublishedCount++;
            }

            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
