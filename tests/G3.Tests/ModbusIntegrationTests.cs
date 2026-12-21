using System.Diagnostics;
using System.Globalization;
using System.Threading.Channels;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Drivers.Modbus;
using G3.Simulator.Modbus;
using G3.Simulator.Physics;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace G3.Tests;

public sealed class ModbusIntegrationTests
{
    [Fact]
    public async Task BatchesContiguousRegistersAndReconnectsWithinTenSecondsAfterServerRestart()
    {
        var sim = new InjectionLineSimulation(new SimulationOptions { Seed = 7 });
        sim.Step(TimeSpan.FromSeconds(10));

        await using var server = new PlantModbusServer(sim, port: 0);
        await server.StartAsync();
        var port = server.BoundPort;

        var tags = Enumerable.Range(10, 10)
            .Select(addr => new TagDefinition
            {
                Path = $"acme/laguna/moldeo/linea1/iny02/reg_{addr}",
                Source = "plc-modbus",
                Address = addr.ToString(CultureInfo.InvariantCulture),
                DataType = TagDataType.UInt16,
                SamplingMs = 150
            })
            .ToList();

        var sourceConfig = new SourceConfig
        {
            Name = "plc-modbus",
            Type = "modbus",
            Host = "127.0.0.1",
            Port = port,
            UnitId = 1,
            MaxBatchRegisters = 120,
            MaxBatchGap = 8,
            DefaultSamplingMs = 150,
            ReconnectDelayMs = 300,
            TimeoutMs = 1500
        };

        await using var source = new ModbusSource(sourceConfig, tags, NullLogger<ModbusSource>.Instance);
        Assert.Single(source.Batches); // All 10 contiguous registers batched into 1 TCP request!

        var channel = Channel.CreateUnbounded<Sample>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var runTask = source.RunAsync(channel.Writer, cts.Token);

        // 1. Wait for initial 10 Good samples (1 single Modbus request)
        var initialGood = await ReadUntilAsync(channel.Reader, s => s.Quality == SampleQuality.Good, targetCount: 10, cts.Token);
        Assert.Equal(10, initialGood.Count);
        Assert.True(server.RequestsServed <= 3, $"Expected batched reads, but server saw {server.RequestsServed} requests.");

        // 2. Kill the Modbus server -> expect BAD quality samples
        await server.StopAsync();
        var badSamples = await ReadUntilAsync(channel.Reader, s => s.Quality == SampleQuality.Bad, targetCount: 1, cts.Token);
        Assert.NotEmpty(badSamples);

        // 3. Restart server on same port and measure recovery latency
        await using var restartedServer = new PlantModbusServer(sim, port: port);
        var sw = Stopwatch.StartNew();
        await restartedServer.StartAsync();

        var recovered = await ReadUntilAsync(channel.Reader, s => s.Quality == SampleQuality.Good, targetCount: 10, cts.Token);
        sw.Stop();

        Assert.Equal(10, recovered.Count);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(10), $"Modbus reconnect took {sw.Elapsed.TotalSeconds:F2}s (SLA < 10s).");
        Assert.True(source.GetHealth().ReconnectCount >= 1);

        await cts.CancelAsync();
        await runTask;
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
