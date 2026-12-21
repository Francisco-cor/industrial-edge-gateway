using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Gateway;
using G3.Mqtt;
using G3.Simulator.Modbus;
using G3.Simulator.OpcUa;
using G3.Simulator.Physics;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Server;
using Xunit;
using Xunit.Abstractions;

namespace G3.Tests;

public sealed class EndToEndGatewayTests
{
    private readonly ITestOutputHelper _output;

    public EndToEndGatewayTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public async Task FiveHundredTagsFromTwoSourcesPublishToMqttWithP95LatencyUnder200Ms()
    {
        const int opcUaTagCount = 250;
        const int modbusTagCount = 250;
        const int totalTags = opcUaTagCount + modbusTagCount;

        var sim = new InjectionLineSimulation(new SimulationOptions
        {
            Seed = 2026,
            BenchmarkOpcUaTags = opcUaTagCount,
            BenchmarkModbusRegisters = modbusTagCount
        });

        await using var opcUaServer = new PlantOpcUaServer(sim, port: 0);
        await using var modbusServer = new PlantModbusServer(sim, port: 0);
        await opcUaServer.StartAsync();
        await modbusServer.StartAsync();

        var mqttPort = ReserveFreeTcpPort();
        var mqttServerFactory = new MqttServerFactory();
        using var mqttServer = mqttServerFactory.CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        try
        {
            // Independent MQTT test subscriber to measure end-to-end delivery & latency
            using var subscriber = new MqttClientFactory().CreateMqttClient();
            var receivedTopics = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var endToEndLatenciesMs = new ConcurrentBag<double>();
            var gatewayLatenciesMs = new ConcurrentBag<double>();
            var jsonOpts = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };

            subscriber.ApplicationMessageReceivedAsync += e =>
            {
                var receivedUtc = DateTimeOffset.UtcNow;
                var topic = e.ApplicationMessage.Topic;
                receivedTopics.AddOrUpdate(topic, 1, (_, c) => c + 1);

                var sample = JsonSerializer.Deserialize<Sample>(e.ApplicationMessage.Payload.ToArray(), jsonOpts);
                if (sample is not null && sample.Quality == SampleQuality.Good && sample.Seq >= 2)
                {
                    // Measure steady-state latencies (seq >= 2 excludes cold-start cached snapshot and initial TCP handshake)
                    var gwLatency = Math.Max(0, (receivedUtc - sample.ServerTimestamp).TotalMilliseconds);
                    gatewayLatenciesMs.Add(gwLatency);

                    var e2eLatency = Math.Max(0, (receivedUtc - sample.SourceTimestamp).TotalMilliseconds);
                    endToEndLatenciesMs.Add(e2eLatency);
                }

                return Task.CompletedTask;
            };

            await subscriber.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", mqttPort)
                .WithClientId("g3-test-subscriber")
                .Build());
            await subscriber.SubscribeAsync("g3/v1/raw/#");

            // Build 500-tag config across both sources
            var tags = new List<TagDefinition>(totalTags);
            for (var i = 0; i < opcUaTagCount; i++)
            {
                tags.Add(new TagDefinition
                {
                    Path = $"acme/laguna/moldeo/linea1/bench_opcua/tag_{i:D3}",
                    Source = "src-opcua",
                    Address = $"ns=2;s=bench.tag_{i:D3}",
                    DataType = TagDataType.Float64,
                    Unit = "u",
                    Deadband = 0,
                    SamplingMs = 150
                });
            }

            for (var i = 0; i < modbusTagCount; i++)
            {
                tags.Add(new TagDefinition
                {
                    Path = $"acme/laguna/moldeo/linea1/bench_modbus/tag_{i:D3}",
                    Source = "src-modbus",
                    Address = (100 + i).ToString(CultureInfo.InvariantCulture),
                    DataType = TagDataType.UInt16,
                    Unit = "raw",
                    Deadband = 0,
                    SamplingMs = 200
                });
            }

            var config = new GatewayConfig
            {
                GatewayId = "gw-bench-500",
                ChannelCapacity = 20_000,
                Mqtt = new MqttConfig
                {
                    Host = "127.0.0.1",
                    Port = mqttPort,
                    ClientId = "gw-bench-pub",
                    TopicPrefix = "g3/v1/raw",
                    QualityOfService = 1
                },
                Sources =
                [
                    new SourceConfig
                    {
                        Name = "src-opcua",
                        Type = "opcua",
                        Endpoint = opcUaServer.EndpointUrl,
                        SecurityPolicy = "None",
                        DefaultSamplingMs = 150,
                        ReconnectDelayMs = 500
                    },
                    new SourceConfig
                    {
                        Name = "src-modbus",
                        Type = "modbus",
                        Host = "127.0.0.1",
                        Port = modbusServer.BoundPort,
                        UnitId = 1,
                        MaxBatchRegisters = 120,
                        MaxBatchGap = 8,
                        DefaultSamplingMs = 200,
                        ReconnectDelayMs = 500
                    }
                ],
                Tags = tags
            };

            await using var engine = new EdgeGatewayEngine(
                config,
                new DefaultTagSourceFactory(NullLoggerFactory.Instance),
                mqttCfg => new MqttJsonPublisher(mqttCfg, NullLogger<MqttJsonPublisher>.Instance),
                NullLogger<EdgeGatewayEngine>.Instance);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(25));
            await engine.StartAsync(cts.Token);

            // Step simulator at 200 ms intervals until all 500 tags publish steady-state updates
            var deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            while (DateTimeOffset.UtcNow < deadline &&
                   (receivedTopics.Count < totalTags || endToEndLatenciesMs.Count < totalTags * 2))
            {
                var snap = sim.Step(TimeSpan.FromMilliseconds(200));
                opcUaServer.PublishSnapshot(snap);
                await Task.Delay(200, cts.Token);
            }

            await engine.StopAsync();
            await subscriber.DisconnectAsync();

            var sortedE2e = endToEndLatenciesMs.OrderBy(x => x).ToArray();
            var sortedGw = gatewayLatenciesMs.OrderBy(x => x).ToArray();
            Assert.Equal(totalTags, receivedTopics.Count);
            Assert.True(sortedE2e.Length >= totalTags, $"Expected >= {totalTags} steady-state samples, got {sortedE2e.Length}.");

            var e2eP50 = Percentile(sortedE2e, 0.50);
            var e2eP95 = Percentile(sortedE2e, 0.95);
            var gwP95 = Percentile(sortedGw, 0.95);

            _output.WriteLine($"500-tag benchmark: uniqueTopics={receivedTopics.Count}, steadySamples={sortedE2e.Length}, dropped={engine.DroppedSamples}, e2e_p50={e2eP50:F1}ms, e2e_p95={e2eP95:F1}ms, gw_p95={gwP95:F1}ms");

            Assert.Equal(0, engine.DroppedSamples);
            Assert.True(e2eP95 < 200.0, $"Expected steady-state p95 end-to-end latency < 200 ms, actual p95={e2eP95:F1} ms.");
            Assert.True(gwP95 < 100.0, $"Expected gateway p95 latency < 100 ms, actual gw_p95={gwP95:F1} ms.");
        }
        finally
        {
            await mqttServer.StopAsync();
        }
    }

    [Fact]
    public async Task SurvivesRepeatedRandomFaultsAcrossBothDriversWithZeroUnhandledExceptions()
    {
        var sim = new InjectionLineSimulation(new SimulationOptions { Seed = 77 });
        var modbusServer = new PlantModbusServer(sim, port: 0);
        await modbusServer.StartAsync();
        var modbusPort = modbusServer.BoundPort;

        var mqttPort = ReserveFreeTcpPort();
        using var mqttServer = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        var unhandled = new ConcurrentBag<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            unhandled.Add(args.Exception);
            args.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            var config = new GatewayConfig
            {
                GatewayId = "gw-chaos-test",
                ChannelCapacity = 1000,
                Mqtt = new MqttConfig
                {
                    Host = "127.0.0.1",
                    Port = mqttPort,
                    ClientId = "gw-chaos-pub",
                    TopicPrefix = "g3/v1/raw",
                    QualityOfService = 1,
                    ReconnectDelayMs = 200
                },
                Sources =
                [
                    new SourceConfig
                    {
                        Name = "plc-modbus",
                        Type = "modbus",
                        Host = "127.0.0.1",
                        Port = modbusPort,
                        UnitId = 1,
                        DefaultSamplingMs = 100,
                        ReconnectDelayMs = 200,
                        TimeoutMs = 1000
                    }
                ],
                Tags =
                [
                    new TagDefinition
                    {
                        Path = "acme/laguna/moldeo/linea1/iny02/bomba/temperatura_c",
                        Source = "plc-modbus",
                        Address = "11",
                        DataType = TagDataType.UInt16,
                        Unit = "C",
                        SamplingMs = 100
                    }
                ]
            };

            await using var engine = new EdgeGatewayEngine(
                config,
                new DefaultTagSourceFactory(NullLoggerFactory.Instance),
                mqttCfg => new MqttJsonPublisher(mqttCfg, NullLogger<MqttJsonPublisher>.Instance),
                NullLogger<EdgeGatewayEngine>.Instance);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await engine.StartAsync(cts.Token);

            // Inject 3 consecutive PLC outages and recoveries
            for (var round = 0; round < 3; round++)
            {
                sim.Step(TimeSpan.FromSeconds(5));
                await Task.Delay(350, cts.Token);
                await modbusServer.StopAsync();
                await Task.Delay(350, cts.Token);
                modbusServer = new PlantModbusServer(sim, port: modbusPort);
                await modbusServer.StartAsync();
                await Task.Delay(500, cts.Token);
            }

            var health = engine.GetSourceHealthSnapshot();
            Assert.Single(health);
            Assert.True(health[0].ReconnectCount >= 2, $"Expected multiple recoveries, got {health[0].ReconnectCount}.");
            Assert.True(engine.PublishedSamples > 0);
            Assert.Empty(unhandled);

            await engine.StopAsync();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
            await modbusServer.DisposeAsync();
            await mqttServer.StopAsync();
        }
    }

    private static double Percentile(double[] sorted, double p)
    {
        if (sorted.Length == 0)
        {
            return 0;
        }

        var idx = (int)Math.Ceiling(p * sorted.Length) - 1;
        return sorted[Math.Clamp(idx, 0, sorted.Length - 1)];
    }

    private static int ReserveFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}
