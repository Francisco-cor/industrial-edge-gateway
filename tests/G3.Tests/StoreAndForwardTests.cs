using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Core.Pipeline;
using G3.Gateway;
using G3.Simulator.Modbus;
using G3.Simulator.Physics;
using G3.Sparkplug;
using G3.Sparkplug.Proto;
using G3.StoreAndForward;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Server;
using Xunit;
using Xunit.Abstractions;

namespace G3.Tests;

public sealed class StoreAndForwardTests
{
    private readonly ITestOutputHelper _output;

    public StoreAndForwardTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public async Task UsesSqliteWalAndDiskFullPolicyEvictsOldestLowPriorityWhileNeverDroppingAlarms()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-saf-diskfull-{Guid.NewGuid():N}.db");
        try
        {
            var cfg = new StoreAndForwardConfig
            {
                Enabled = true,
                DatabasePath = dbPath,
                MaxDiskBytes = 12 * 1024, // Tight 12 KB budget to force eviction
                MaxRows = 100
            };

            await using var store = new SqliteSampleStore(cfg, NullLogger<SqliteSampleStore>.Instance);
            Assert.Equal("wal", store.GetJournalMode(), ignoreCase: true);

            var policyMetricsEmitted = 0;
            store.DiskPolicyEvictionOccurred += _ => Interlocked.Increment(ref policyMetricsEmitted);

            var t0 = DateTimeOffset.UtcNow;

            // 1. Insert 20 Alarm samples first (oldest!) -> MUST NEVER be evicted
            var alarms = Enumerable.Range(1, 20).Select(i => new Sample
            {
                TagPath = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms",
                Value = 8.0 + (i * 0.1),
                Quality = SampleQuality.Good,
                Priority = SamplePriority.Alarm,
                SourceTimestamp = t0.AddSeconds(i),
                ServerTimestamp = t0.AddSeconds(i),
                Seq = i
            }).ToList();
            await store.EnqueueBatchAsync(alarms);

            // 2. Flood with 250 Low-priority samples -> must trigger eviction, never crash, never drop alarms
            var lowPrio = Enumerable.Range(1, 250).Select(i => new Sample
            {
                TagPath = "acme/laguna/moldeo/linea1/iny03/motor/vibracion_rms",
                Value = 1.5,
                Quality = SampleQuality.Good,
                Priority = SamplePriority.Low,
                SourceTimestamp = t0.AddSeconds(20 + i),
                ServerTimestamp = t0.AddSeconds(20 + i),
                Seq = i
            }).ToList();
            await store.EnqueueBatchAsync(lowPrio);

            var metrics = store.GetMetrics();
            Assert.True(policyMetricsEmitted > 0, "Expected disk-full policy metric callback to fire.");
            Assert.True(metrics.EvictedTotal > 0, "Expected oldest low-priority rows to be evicted.");
            Assert.True(metrics.QueuedCount <= cfg.MaxRows);

            // Drain everything and verify ALL 20 alarms survived intact!
            var surviving = await store.PeekBatchAsync(500);
            var survivingAlarms = surviving.Where(r => r.Sample.Priority == SamplePriority.Alarm).ToList();
            Assert.Equal(20, survivingAlarms.Count);
            Assert.Equal(Enumerable.Range(1, 20).Select(i => (long)i), survivingAlarms.Select(r => r.Sample.Seq));

            // Surviving low-priority samples must be the NEWEST ones (oldest were evicted first)
            var survivingLow = surviving.Where(r => r.Sample.Priority == SamplePriority.Low).ToList();
            Assert.NotEmpty(survivingLow);
            Assert.True(survivingLow.Min(r => r.Sample.Seq) > 100, "Oldest low-priority samples should have been evicted first.");
        }
        finally
        {
            CleanupSqliteFiles(dbPath);
        }
    }

    [Fact]
    public async Task NetworkOutageViaFaultProxyPreservesZeroLossOrderHistoricalFlagAndDedup()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-saf-outage-{Guid.NewGuid():N}.db");
        var sim = new InjectionLineSimulation(new SimulationOptions { Seed = 2026, TimeScale = 5.0 });
        await using var modbusServer = new PlantModbusServer(sim, port: 0);
        await modbusServer.StartAsync();

        var mqttPort = ReserveFreeTcpPort();
        using var mqttServer = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        await using var proxy = new TcpFaultProxy("127.0.0.1", mqttPort);
        await proxy.StartAsync();

        try
        {
            using var subscriber = new MqttClientFactory().CreateMqttClient();
            var dedup = new SampleDeduplicator();
            var receivedPerTag = new ConcurrentDictionary<string, ConcurrentQueue<(long Seq, long SourceTsMs, bool IsHistorical)>>(StringComparer.Ordinal);
            var historicalCount = 0;
            var ndeathSeen = 0;

            subscriber.ApplicationMessageReceivedAsync += e =>
            {
                var topic = e.ApplicationMessage.Topic;
                if (topic.Contains("/NDEATH/", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref ndeathSeen);
                    return Task.CompletedTask;
                }

                if (topic.Contains("/DDATA/", StringComparison.Ordinal))
                {
                    var payload = SparkplugPayloadCodec.Decode(e.ApplicationMessage.Payload.ToArray());
                    foreach (var m in payload.Metrics)
                    {
                        if (m.Properties is null)
                        {
                            continue;
                        }

                        var propMap = m.Properties.Keys.Zip(m.Properties.Values).ToDictionary(kv => kv.First, kv => kv.Second, StringComparer.Ordinal);
                        var tagPath = propMap["Isa95Path"].StringValue;
                        var tagSeq = unchecked((long)propMap["TagSeq"].LongValue);
                        var sourceTsMs = unchecked((long)m.Timestamp);

                        if (dedup.TryAccept(new SampleDedupKey(tagPath, sourceTsMs, tagSeq)))
                        {
                            if (m.IsHistorical)
                            {
                                Interlocked.Increment(ref historicalCount);
                            }

                            var q = receivedPerTag.GetOrAdd(tagPath, _ => new ConcurrentQueue<(long, long, bool)>());
                            q.Enqueue((tagSeq, sourceTsMs, m.IsHistorical));
                        }
                    }
                }

                return Task.CompletedTask;
            };

            await subscriber.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", mqttPort)
                .WithClientId("g3-outage-verifier")
                .Build());
            await subscriber.SubscribeAsync("spBv1.0/#");

            var tags = Enumerable.Range(10, 5).Select(addr => new TagDefinition
            {
                Path = $"acme/laguna/moldeo/linea1/iny02/reg_{addr}",
                Source = "plc-modbus",
                Address = addr.ToString(CultureInfo.InvariantCulture),
                DataType = TagDataType.UInt16,
                Unit = "raw",
                Deadband = 0,
                SamplingMs = 100
            }).ToList();

            var config = new GatewayConfig
            {
                GatewayId = "gw-saf-outage-test",
                ChannelCapacity = 5000,
                Mqtt = new MqttConfig
                {
                    Host = "127.0.0.1",
                    Port = proxy.ListenPort,
                    ClientId = "gw-saf-node",
                    Protocol = "sparkplugb",
                    QualityOfService = 1,
                    ReconnectDelayMs = 200
                },
                Sparkplug = new SparkplugConfig { UseAliases = true },
                StoreAndForward = new StoreAndForwardConfig
                {
                    Enabled = true,
                    DatabasePath = dbPath,
                    MaxDiskBytes = 10 * 1024 * 1024,
                    MaxRows = 100_000,
                    MaxDrainSamplesPerSecond = 2000,
                    DrainBatchSize = 50
                },
                Sources =
                [
                    new SourceConfig
                    {
                        Name = "plc-modbus",
                        Type = "modbus",
                        Host = "127.0.0.1",
                        Port = modbusServer.BoundPort,
                        UnitId = 1,
                        DefaultSamplingMs = 100,
                        ReconnectDelayMs = 200
                    }
                ],
                Tags = tags
            };

            await using var engine = new EdgeGatewayEngine(
                config,
                new DefaultTagSourceFactory(NullLoggerFactory.Instance),
                cfg => EdgeGatewayEngine.CreateDefaultPublisher(cfg, NullLoggerFactory.Instance),
                NullLoggerFactory.Instance);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(25));
            await engine.StartAsync(cts.Token);

            // 1. Wait for live online samples
            await WaitUntilAsync(() => dedup.UniqueCount >= 15, TimeSpan.FromSeconds(8));

            // 2. Cut network via TCP fault proxy -> keep stepping PLC while offline for 1.5s!
            proxy.SetOffline(true);
            for (var i = 0; i < 10; i++)
            {
                sim.Step(TimeSpan.FromMilliseconds(150));
                await Task.Delay(150, cts.Token);
            }

            Assert.True(engine.Store!.QueuedCount >= 20, $"Expected samples buffered on disk during outage, got {engine.Store.QueuedCount}.");
            Assert.Equal(0, engine.DroppedSamples);

            // 3. Restore network -> verify NDEATH happened, queue drains to 0, historical samples arrive in strict order!
            proxy.SetOffline(false);
            await WaitUntilAsync(() => engine.Store.QueuedCount == 0 && Volatile.Read(ref historicalCount) > 0, TimeSpan.FromSeconds(10));
            await Task.Delay(300, cts.Token);

            await engine.StopAsync();
            await subscriber.DisconnectAsync();

            Assert.True(Volatile.Read(ref ndeathSeen) >= 1, "Expected broker LWT NDEATH during hard network cut.");
            Assert.True(Volatile.Read(ref historicalCount) >= 20, $"Expected >= 20 historical drained samples, got {historicalCount}.");

            // Verify ZERO sequence gaps and strictly increasing order per tag across online -> outage -> drain -> online!
            foreach (var tag in tags)
            {
                Assert.True(receivedPerTag.TryGetValue(tag.Path, out var seqQueue));
                var seqs = seqQueue.Select(x => x.Seq).ToArray();
                Assert.True(seqs.Length >= 10, $"Expected >= 10 samples for {tag.Path}, got {seqs.Length}.");

                for (var i = 1; i < seqs.Length; i++)
                {
                    Assert.Equal(seqs[i - 1] + 1, seqs[i]);
                }
            }

            // Verify deterministic deduplication detects replayed keys
            var firstSample = receivedPerTag[tags[0].Path].First();
            Assert.False(dedup.TryAccept(new SampleDedupKey(tags[0].Path, firstSample.SourceTsMs, firstSample.Seq)));
            Assert.True(dedup.DuplicateCount >= 1);
        }
        finally
        {
            await mqttServer.StopAsync();
            CleanupSqliteFiles(dbPath);
        }
    }

    [Fact]
    public async Task FiveHundredTagsOutageScaleDrainPreservesZeroLossOrderAndMeasuresDiskAndThroughput()
    {
        // Fast CI verification: 500 tags x 60 seconds = 30,000 samples (exact 1:60 scale of 1-hour 1.8M outage)
        const int tagCount = 500;
        const int outageSeconds = 60;
        const int totalGenerated = tagCount * outageSeconds;

        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-saf-scale-{Guid.NewGuid():N}.db");
        try
        {
            var safConfig = new StoreAndForwardConfig
            {
                Enabled = true,
                DatabasePath = dbPath,
                MaxDiskBytes = 512L * 1024 * 1024,
                MaxRows = 2_000_000,
                MaxDrainSamplesPerSecond = 100_000, // Fast in-test drain cap
                DrainBatchSize = 500
            };

            var tags = Enumerable.Range(0, tagCount)
                .Select(i => new TagDefinition
                {
                    Path = $"acme/laguna/moldeo/linea1/cell_{i / 50:D2}/tag_{i:D3}",
                    Source = "plc-sim",
                    Address = i.ToString(CultureInfo.InvariantCulture),
                    DataType = TagDataType.Float64,
                    Unit = "u"
                })
                .ToList();

            await using var store = new SqliteSampleStore(safConfig, NullLogger<SqliteSampleStore>.Instance);

            var t0 = new DateTimeOffset(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
            var enqueueSw = Stopwatch.StartNew();
            var tickBatch = new List<Sample>(tagCount);

            for (var sec = 1; sec <= outageSeconds; sec++)
            {
                tickBatch.Clear();
                var ts = t0.AddSeconds(sec);
                for (var t = 0; t < tagCount; t++)
                {
                    tickBatch.Add(new Sample
                    {
                        TagPath = tags[t].Path,
                        Value = 20.0 + (sec * 0.01) + (t * 0.1),
                        Quality = SampleQuality.Good,
                        SourceTimestamp = ts,
                        ServerTimestamp = ts.AddMilliseconds(5),
                        Seq = sec,
                        Unit = "u"
                    });
                }

                await store.EnqueueBatchAsync(tickBatch);
            }

            enqueueSw.Stop();
            var peakDiskBytes = store.GetDiskUsageBytes();
            Assert.Equal(totalGenerated, store.QueuedCount);

            // Drain through StoreAndForwardDrainer into an in-memory Sparkplug Protobuf verifying publisher
            var verifyingPublisher = new ProtobufVerifyingPublisher(tags);
            var drainer = new StoreAndForwardDrainer(store, safConfig, NullLogger<StoreAndForwardDrainer>.Instance);

            var drainSw = Stopwatch.StartNew();
            while (store.QueuedCount > 0)
            {
                await drainer.DrainOnceAsync(verifyingPublisher, CancellationToken.None);
            }

            drainSw.Stop();

            Assert.Equal(totalGenerated, verifyingPublisher.PublishedCount);
            Assert.Equal(totalGenerated, verifyingPublisher.HistoricalCount);
            Assert.Equal(0, verifyingPublisher.OutOfOrderCount);
            Assert.Equal(totalGenerated, verifyingPublisher.Deduplicator.UniqueCount);

            _output.WriteLine(
                $"Store-and-Forward 500-tag x {outageSeconds}s outage: generated={totalGenerated}, drained={verifyingPublisher.PublishedCount}, " +
                $"enqueue={enqueueSw.Elapsed.TotalMilliseconds:F0}ms, drain={drainSw.Elapsed.TotalMilliseconds:F0}ms, " +
                $"peakDisk={peakDiskBytes / (1024.0 * 1024.0):F2}MB ({peakDiskBytes / (double)totalGenerated:F1} B/sample).");
        }
        finally
        {
            CleanupSqliteFiles(dbPath);
        }
    }

    private sealed class ProtobufVerifyingPublisher : G3.Core.Abstractions.IMqttPublisher
    {
        private readonly Dictionary<string, (TagDefinition Tag, string MetricName, ulong Alias)> _catalog;
        private readonly Dictionary<string, long> _lastSeqByTag = new(StringComparer.Ordinal);
        private long _published;
        private long _historical;
        private long _outOfOrder;
        private ulong _spbSeq;

        public SampleDeduplicator Deduplicator { get; } = new();
        public bool IsConnected => true;
        public bool IsReadyToPublish => true;
        public long PublishedCount => Interlocked.Read(ref _published);
        public long HistoricalCount => Interlocked.Read(ref _historical);
        public long OutOfOrderCount => Interlocked.Read(ref _outOfOrder);

        public ProtobufVerifyingPublisher(IReadOnlyList<TagDefinition> tags)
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

            // Round-trip encode & decode real Sparkplug B Protobuf bytes
            var bytes = SparkplugPayloadCodec.EncodeDeviceData(_spbSeq = (_spbSeq + 1) % 256, DateTimeOffset.UtcNow, items, useAliases: true);
            var decoded = SparkplugPayloadCodec.Decode(bytes);

            foreach (var m in decoded.Metrics)
            {
                if (m.IsHistorical)
                {
                    Interlocked.Increment(ref _historical);
                }

                var propMap = m.Properties.Keys.Zip(m.Properties.Values).ToDictionary(kv => kv.First, kv => kv.Second, StringComparer.Ordinal);
                var tagPath = propMap["Isa95Path"].StringValue;
                var tagSeq = unchecked((long)propMap["TagSeq"].LongValue);
                var sourceTsMs = unchecked((long)m.Timestamp);

                Deduplicator.TryAccept(new SampleDedupKey(tagPath, sourceTsMs, tagSeq));
                if (_lastSeqByTag.TryGetValue(tagPath, out var prev) && tagSeq != prev + 1)
                {
                    Interlocked.Increment(ref _outOfOrder);
                }

                _lastSeqByTag[tagPath] = tagSeq;
                Interlocked.Increment(ref _published);
            }

            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(25);
        }

        Assert.True(condition(), $"Condition was not met within {timeout.TotalSeconds:F1}s.");
    }

    private static int ReserveFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static void CleanupSqliteFiles(string dbPath)
    {
        foreach (var path in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
        {
            try
            {
                if (File.Exists(path))
                {
                    File.Delete(path);
                }
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }
}
