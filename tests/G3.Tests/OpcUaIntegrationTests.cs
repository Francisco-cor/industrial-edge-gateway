using System.Diagnostics;
using System.Globalization;
using System.Threading.Channels;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Drivers.OpcUa;
using G3.Simulator.OpcUa;
using G3.Simulator.Physics;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace G3.Tests;

public sealed class OpcUaIntegrationTests
{
    [Fact]
    public async Task SubscribesViaMonitoredItemsAndRecreatesSubscriptionAfterServerRestartWithinTenSeconds()
    {
        var sim = new InjectionLineSimulation(new SimulationOptions { Seed = 99, TimeScale = 10.0 });
        await using var server1 = new PlantOpcUaServer(sim, port: 0);
        await server1.StartAsync();
        var port = server1.Port;
        var endpoint = server1.EndpointUrl;

        var tags = new List<TagDefinition>
        {
            new()
            {
                Path = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms",
                Source = "plc-opcua",
                Address = "ns=2;s=iny01.motor.vibration_rms",
                DataType = TagDataType.Float64,
                Unit = "mm/s",
                Deadband = 0.0,
                SamplingMs = 100
            },
            new()
            {
                Path = "acme/laguna/moldeo/linea1/iny01/estado",
                Source = "plc-opcua",
                Address = "ns=2;s=iny01.state",
                DataType = TagDataType.String,
                Deadband = 0.0,
                SamplingMs = 100
            }
        };

        var sourceConfig = new SourceConfig
        {
            Name = "plc-opcua",
            Type = "opcua",
            Endpoint = endpoint,
            SecurityPolicy = "None",
            DefaultSamplingMs = 100,
            ReconnectDelayMs = 400,
            TimeoutMs = 3000
        };

        await using var source = new OpcUaSource(sourceConfig, tags, NullLogger<OpcUaSource>.Instance);
        var channel = Channel.CreateUnbounded<Sample>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        // Drive simulation ticks in background so MonitoredItems fire continuously
        PlantOpcUaServer? activeServer = server1;
        var tickerTask = Task.Run(async () =>
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(120));
            while (!cts.IsCancellationRequested && await timer.WaitForNextTickAsync(cts.Token))
            {
                var snap = sim.Step(TimeSpan.FromMilliseconds(120));
                activeServer?.PublishSnapshot(snap);
            }
        }, CancellationToken.None);

        var runTask = source.RunAsync(channel.Writer, cts.Token);

        // 1. Verify initial subscription samples arrive with Good quality & valid SourceTimestamp
        var initialSamples = await ReadUntilAsync(
            channel.Reader,
            s => s.Quality == SampleQuality.Good && s.TagPath.EndsWith("vibracion_rms", StringComparison.Ordinal),
            targetCount: 3,
            cts.Token);

        Assert.Equal(3, initialSamples.Count);
        Assert.All(initialSamples, s =>
        {
            Assert.NotEqual(default, s.SourceTimestamp);
            Assert.NotEqual(default, s.ServerTimestamp);
            Assert.True(Convert.ToDouble(s.Value, CultureInfo.InvariantCulture) > 0);
        });

        // 2. Kill the OPC UA server!
        activeServer = null;
        await server1.StopAsync();

        // Wait for KeepAlive failure -> BAD quality emission
        var bad = await ReadUntilAsync(channel.Reader, s => s.Quality == SampleQuality.Bad, targetCount: 1, cts.Token);
        Assert.NotEmpty(bad);

        // 3. Start a brand-new OPC UA server on the exact same port and measure recovery
        await using var server2 = new PlantOpcUaServer(sim, port: port);
        var sw = Stopwatch.StartNew();
        await server2.StartAsync();
        activeServer = server2;

        // Drain any residual samples and confirm fresh Good samples arrive after reconnect
        var recovered = await ReadUntilAsync(
            channel.Reader,
            s => s.Quality == SampleQuality.Good && s.TagPath.EndsWith("vibracion_rms", StringComparison.Ordinal) && s.SourceTimestamp >= DateTimeOffset.UtcNow.AddSeconds(-2),
            targetCount: 2,
            cts.Token);
        sw.Stop();

        Assert.Equal(2, recovered.Count);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(10), $"OPC UA reconnect took {sw.Elapsed.TotalSeconds:F2}s (SLA < 10s).");
        Assert.True(source.GetHealth().ReconnectCount >= 1);

        await cts.CancelAsync();
        await Task.WhenAll(runTask, tickerTask.ContinueWith(_ => { }, TaskScheduler.Default));
    }

    private static async Task<List<Sample>> ReadUntilAsync(
        ChannelReader<Sample> reader,
        Func<Sample, bool> predicate,
        int targetCount,
        CancellationToken ct)
    {
        var matches = new List<Sample>(targetCount);
        await foreach (var sample in reader.ReadAllAsync(ct))
        {
            if (predicate(sample))
            {
                matches.Add(sample);
                if (matches.Count >= targetCount)
                {
                    break;
                }
            }
        }

        return matches;
    }
}
