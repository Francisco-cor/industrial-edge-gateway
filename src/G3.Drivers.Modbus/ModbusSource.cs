using System.Threading.Channels;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using Microsoft.Extensions.Logging;

namespace G3.Drivers.Modbus;

/// <summary>
/// Read-only Modbus TCP ITagSource using contiguous register batching and automatic reconnection.
/// </summary>
public sealed class ModbusSource : ITagSource
{
    private readonly SourceConfig _config;
    private readonly IReadOnlyList<TagDefinition> _tags;
    private readonly IReadOnlyList<RegisterBatch> _batches;
    private readonly ILogger<ModbusSource> _logger;
    private readonly ModbusTcpReadOnlyClient _client;
    private readonly TimeSpan _pollInterval;

    private volatile bool _isConnected;
    private long _reconnectCount;
    private long _samplesProduced;
    private long _badSamplesProduced;
    private DateTimeOffset? _lastSampleUtc;
    private string? _lastError;

    public string Name => _config.Name;
    public string Protocol => "modbus";
    public IReadOnlyList<RegisterBatch> Batches => _batches;

    public ModbusSource(SourceConfig config, IReadOnlyList<TagDefinition> tags, ILogger<ModbusSource> logger)
    {
        _config = config;
        _tags = tags;
        _logger = logger;

        var host = config.Host ?? throw new ArgumentException($"Modbus source '{config.Name}' requires Host.", nameof(config));
        _client = new ModbusTcpReadOnlyClient(host, config.Port, TimeSpan.FromMilliseconds(config.TimeoutMs));
        _batches = RegisterBatchPlanner.Plan(tags, config.MaxBatchRegisters, config.MaxBatchGap);

        var minTagSampling = tags.Count > 0 ? tags.Min(t => t.SamplingMs) : config.DefaultSamplingMs;
        _pollInterval = TimeSpan.FromMilliseconds(Math.Max(50, Math.Min(minTagSampling, config.DefaultSamplingMs)));
    }

    public SourceHealth GetHealth() =>
        new(
            Name,
            Protocol,
            _isConnected,
            Interlocked.Read(ref _reconnectCount),
            Interlocked.Read(ref _samplesProduced),
            Interlocked.Read(ref _badSamplesProduced),
            _lastSampleUtc,
            _lastError);

    public async Task RunAsync(ChannelWriter<Sample> writer, CancellationToken cancellationToken)
    {
        var hasConnectedOnce = false;
        var reconnectDelay = TimeSpan.FromMilliseconds(Math.Max(100, _config.ReconnectDelayMs));

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await _client.ConnectAsync(cancellationToken);
                _isConnected = true;
                _lastError = null;

                if (hasConnectedOnce)
                {
                    Interlocked.Increment(ref _reconnectCount);
                    _logger.LogInformation("Modbus source '{Source}' reconnected to {Host}:{Port} ({Batches} batches for {Tags} tags).",
                        Name, _config.Host, _config.Port, _batches.Count, _tags.Count);
                }
                else
                {
                    hasConnectedOnce = true;
                    _logger.LogInformation("Modbus source '{Source}' connected to {Host}:{Port} ({Batches} batches for {Tags} tags).",
                        Name, _config.Host, _config.Port, _batches.Count, _tags.Count);
                }

                await PollLoopAsync(writer, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _isConnected = false;
                _lastError = ex.Message;
                _client.Disconnect();

                _logger.LogWarning(ex, "Modbus source '{Source}' disconnected ({Host}:{Port}); emitting BAD quality and retrying in {DelayMs} ms.",
                    Name, _config.Host, _config.Port, reconnectDelay.TotalMilliseconds);

                await EmitBadQualityAsync(writer, cancellationToken);

                try
                {
                    await Task.Delay(reconnectDelay, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        _isConnected = false;
        _client.Disconnect();
    }

    private async Task PollLoopAsync(ChannelWriter<Sample> writer, CancellationToken ct)
    {
        // Immediate first poll upon connection, then periodic.
        await PollOnceAsync(writer, ct);

        using var timer = new PeriodicTimer(_pollInterval);
        while (await timer.WaitForNextTickAsync(ct))
        {
            await PollOnceAsync(writer, ct);
        }
    }

    private async Task PollOnceAsync(ChannelWriter<Sample> writer, CancellationToken ct)
    {
        foreach (var batch in _batches)
        {
            var registers = await _client.ReadRegistersAsync(
                _config.UnitId,
                batch.Area,
                batch.StartAddress,
                batch.RegisterCount,
                ct);

            // Modbus TCP does not carry a PLC-side timestamp, so sourceTimestamp reflects
            // acquisition at the PLC response boundary and serverTimestamp reflects gateway ingestion.
            var sourceTs = DateTimeOffset.UtcNow;

            foreach (var planned in batch.Tags)
            {
                var offset = planned.StartAddress - batch.StartAddress;
                var value = RegisterBatchPlanner.DecodeValue(registers, offset, planned.Tag);
                var serverTs = DateTimeOffset.UtcNow;

                var sample = new Sample
                {
                    TagPath = planned.Tag.Path,
                    Value = value,
                    Quality = SampleQuality.Good,
                    SourceTimestamp = sourceTs,
                    ServerTimestamp = serverTs,
                    Unit = planned.Tag.Unit,
                    G1AssetCode = planned.Tag.G1AssetCode
                };

                await writer.WriteAsync(sample, ct);
                Interlocked.Increment(ref _samplesProduced);
                _lastSampleUtc = serverTs;
            }
        }
    }

    private async Task EmitBadQualityAsync(ChannelWriter<Sample> writer, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        foreach (var tag in _tags)
        {
            if (ct.IsCancellationRequested)
            {
                break;
            }

            var bad = new Sample
            {
                TagPath = tag.Path,
                Value = null,
                Quality = SampleQuality.Bad,
                SourceTimestamp = now,
                ServerTimestamp = now,
                Unit = tag.Unit,
                G1AssetCode = tag.G1AssetCode
            };

            await writer.WriteAsync(bad, ct);
            Interlocked.Increment(ref _badSamplesProduced);
        }
    }

    public ValueTask DisposeAsync()
    {
        _isConnected = false;
        _client.Dispose();
        return ValueTask.CompletedTask;
    }
}
