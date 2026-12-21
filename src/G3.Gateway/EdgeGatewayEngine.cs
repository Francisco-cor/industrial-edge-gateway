using System.Threading.Channels;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Core.Pipeline;
using G3.Drivers.Modbus;
using G3.Drivers.OpcUa;
using G3.Mqtt;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace G3.Gateway;

public interface ITagSourceFactory
{
    ITagSource Create(SourceConfig sourceConfig, IReadOnlyList<TagDefinition> tags);
}

public sealed class DefaultTagSourceFactory : ITagSourceFactory
{
    private readonly ILoggerFactory _loggerFactory;

    public DefaultTagSourceFactory(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    public ITagSource Create(SourceConfig sourceConfig, IReadOnlyList<TagDefinition> tags)
    {
        if (string.Equals(sourceConfig.Type, "opcua", StringComparison.OrdinalIgnoreCase))
        {
            return new OpcUaSource(sourceConfig, tags, _loggerFactory.CreateLogger<OpcUaSource>());
        }

        if (string.Equals(sourceConfig.Type, "modbus", StringComparison.OrdinalIgnoreCase))
        {
            return new ModbusSource(sourceConfig, tags, _loggerFactory.CreateLogger<ModbusSource>());
        }

        throw new NotSupportedException($"Unsupported source type '{sourceConfig.Type}'.");
    }
}

public sealed record GatewayOptions(string ConfigPath, string SchemaPath);

/// <summary>
/// Core edge gateway orchestrator (BackgroundService):
/// - Maintains one isolated worker per configured ITagSource feeding a bounded Channel&lt;Sample&gt;.
/// - Processes scaling, deadband, and per-tag sequence numbers.
/// - Publishes to MQTT with automatic reconnect.
/// - Supports hot-reloading gateway.yaml without restarting the service.
/// </summary>
public sealed class EdgeGatewayEngine : IAsyncDisposable
{
    private readonly ITagSourceFactory _sourceFactory;
    private readonly Func<MqttConfig, IMqttPublisher> _publisherFactory;
    private readonly ILogger<EdgeGatewayEngine> _logger;
    private readonly SampleProcessor _processor;
    private readonly Channel<Sample> _channel;
    private readonly Lock _reloadLock = new();

    private GatewayConfig _activeConfig;
    private CancellationTokenSource? _engineCts;
    private CancellationTokenSource? _sourcesCts;
    private List<(ITagSource Source, Task Worker)> _sourceWorkers = [];
    private IMqttPublisher? _publisher;
    private Task? _publisherLoop;
    private long _droppedSamples;
    private long _deadbandSuppressed;

    public long DroppedSamples => Interlocked.Read(ref _droppedSamples);
    public long DeadbandSuppressed => Interlocked.Read(ref _deadbandSuppressed);
    public long PublishedSamples => _publisher?.PublishedCount ?? 0;

    public EdgeGatewayEngine(
        GatewayConfig initialConfig,
        ITagSourceFactory sourceFactory,
        Func<MqttConfig, IMqttPublisher> publisherFactory,
        ILogger<EdgeGatewayEngine> logger)
    {
        _activeConfig = initialConfig;
        _sourceFactory = sourceFactory;
        _publisherFactory = publisherFactory;
        _logger = logger;
        _processor = new SampleProcessor(initialConfig.Tags);

        var capacity = Math.Max(16, initialConfig.ChannelCapacity);
        _channel = Channel.CreateBounded<Sample>(
            new BoundedChannelOptions(capacity)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.DropOldest
            },
            _ => Interlocked.Increment(ref _droppedSamples));
    }

    public IReadOnlyList<SourceHealth> GetSourceHealthSnapshot()
    {
        lock (_reloadLock)
        {
            return _sourceWorkers.Select(w => w.Source.GetHealth()).ToList();
        }
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _engineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _publisher = _publisherFactory(_activeConfig.Mqtt);
        _publisherLoop = Task.Run(() => RunPublisherLoopAsync(_engineCts.Token), CancellationToken.None);
        StartSourceWorkers(_activeConfig, _engineCts.Token);

        _logger.LogInformation(
            "EdgeGateway '{GatewayId}' started with {Sources} sources, {Tags} tags, channelCapacity={Capacity}.",
            _activeConfig.GatewayId,
            _activeConfig.Sources.Count,
            _activeConfig.Tags.Count,
            _activeConfig.ChannelCapacity);
        return Task.CompletedTask;
    }

    public async Task ApplyConfigReloadAsync(GatewayConfig newConfig)
    {
        if (_engineCts is null || _engineCts.IsCancellationRequested)
        {
            return;
        }

        _logger.LogInformation(
            "Applying hot-reloaded configuration: {Sources} sources, {Tags} tags.",
            newConfig.Sources.Count,
            newConfig.Tags.Count);

        _processor.UpdateTags(newConfig.Tags);
        await StopSourceWorkersAsync();

        lock (_reloadLock)
        {
            _activeConfig = newConfig;
        }

        StartSourceWorkers(newConfig, _engineCts.Token);
    }

    public async Task StopAsync()
    {
        if (_engineCts is not null)
        {
            await _engineCts.CancelAsync();
        }

        await StopSourceWorkersAsync();
        _channel.Writer.TryComplete();

        if (_publisherLoop is not null)
        {
            try
            {
                await _publisherLoop;
            }
            catch (OperationCanceledException)
            {
                // Expected on shutdown.
            }
        }

        if (_publisher is not null)
        {
            await _publisher.DisposeAsync();
            _publisher = null;
        }

        _engineCts?.Dispose();
        _engineCts = null;
    }

    private void StartSourceWorkers(GatewayConfig config, CancellationToken parentToken)
    {
        var tagsBySource = config.Tags
            .GroupBy(t => t.Source, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<TagDefinition>)g.ToList(), StringComparer.Ordinal);

        var sourcesCts = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
        var workers = new List<(ITagSource, Task)>();

        foreach (var srcConfig in config.Sources)
        {
            var srcTags = tagsBySource.TryGetValue(srcConfig.Name, out var list) ? list : [];
            var source = _sourceFactory.Create(srcConfig, srcTags);
            var worker = Task.Run(async () =>
            {
                try
                {
                    await source.RunAsync(_channel.Writer, sourcesCts.Token);
                }
                catch (OperationCanceledException) when (sourcesCts.IsCancellationRequested)
                {
                    // Normal shutdown or config reload.
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unhandled exception in source worker '{Source}'.", source.Name);
                }
            }, CancellationToken.None);

            workers.Add((source, worker));
        }

        lock (_reloadLock)
        {
            _sourcesCts = sourcesCts;
            _sourceWorkers = workers;
        }
    }

    private async Task StopSourceWorkersAsync()
    {
        CancellationTokenSource? ctsToCancel;
        List<(ITagSource Source, Task Worker)> workersToStop;

        lock (_reloadLock)
        {
            ctsToCancel = _sourcesCts;
            workersToStop = _sourceWorkers;
            _sourcesCts = null;
            _sourceWorkers = [];
        }

        if (ctsToCancel is not null)
        {
            await ctsToCancel.CancelAsync();
        }

        foreach (var (source, worker) in workersToStop)
        {
            try
            {
                await worker.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // Bound teardown latency.
            }

            await source.DisposeAsync();
        }

        ctsToCancel?.Dispose();
    }

    private async Task RunPublisherLoopAsync(CancellationToken ct)
    {
        const int maxWaveSize = 32;
        var reconnectDelay = TimeSpan.FromMilliseconds(Math.Max(200, _activeConfig.Mqtt.ReconnectDelayMs));
        var wave = new List<Sample>(maxWaveSize);
        var waveTags = new HashSet<string>(StringComparer.Ordinal);

        while (await _channel.Reader.WaitToReadAsync(ct))
        {
            wave.Clear();
            waveTags.Clear();

            // Drain up to maxWaveSize distinct-tag samples to pipeline QoS 1 PUBACKs
            // while strictly preserving FIFO order per tag.
            while (wave.Count < maxWaveSize && _channel.Reader.TryPeek(out var peeked))
            {
                if (waveTags.Contains(peeked.TagPath))
                {
                    break;
                }

                if (!_channel.Reader.TryRead(out var rawSample))
                {
                    break;
                }

                var processed = _processor.Process(rawSample);
                if (processed is null)
                {
                    Interlocked.Increment(ref _deadbandSuppressed);
                    continue;
                }

                wave.Add(processed);
                waveTags.Add(processed.TagPath);
            }

            if (wave.Count == 0)
            {
                continue;
            }

            if (wave.Count == 1)
            {
                await PublishWithRetryAsync(wave[0], reconnectDelay, ct);
            }
            else
            {
                var tasks = new Task[wave.Count];
                for (var i = 0; i < wave.Count; i++)
                {
                    tasks[i] = PublishWithRetryAsync(wave[i], reconnectDelay, ct);
                }

                await Task.WhenAll(tasks);
            }
        }
    }

    private async Task PublishWithRetryAsync(Sample processed, TimeSpan reconnectDelay, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (_publisher is not null)
                {
                    await _publisher.PublishAsync(processed, ct);
                }

                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "MQTT publish failed for '{Tag}'; retrying in {DelayMs} ms.",
                    processed.TagPath, reconnectDelay.TotalMilliseconds);
                await Task.Delay(reconnectDelay, ct);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
    }
}

public sealed class GatewayHostedService : BackgroundService
{
    private readonly GatewayOptions _options;
    private readonly ITagSourceFactory _sourceFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<GatewayHostedService> _logger;

    private GatewayConfigWatcher? _watcher;
    private EdgeGatewayEngine? _engine;

    public GatewayHostedService(
        GatewayOptions options,
        ITagSourceFactory sourceFactory,
        ILoggerFactory loggerFactory)
    {
        _options = options;
        _sourceFactory = sourceFactory;
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<GatewayHostedService>();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var loader = GatewayConfigLoader.FromSchemaFile(_options.SchemaPath);
        _watcher = new GatewayConfigWatcher(
            _options.ConfigPath,
            loader,
            _loggerFactory.CreateLogger<GatewayConfigWatcher>());

        _engine = new EdgeGatewayEngine(
            _watcher.CurrentConfig,
            _sourceFactory,
            mqttCfg => new MqttJsonPublisher(mqttCfg, _loggerFactory.CreateLogger<MqttJsonPublisher>()),
            _loggerFactory.CreateLogger<EdgeGatewayEngine>());

        _watcher.ConfigReloaded += newConfig =>
        {
            _ = Task.Run(() => _engine.ApplyConfigReloadAsync(newConfig), CancellationToken.None);
        };

        await _engine.StartAsync(stoppingToken);

        using var healthTimer = new PeriodicTimer(TimeSpan.FromSeconds(10));
        try
        {
            while (await healthTimer.WaitForNextTickAsync(stoppingToken))
            {
                var health = _engine.GetSourceHealthSnapshot();
                foreach (var h in health)
                {
                    _logger.LogInformation(
                        "[Health] source={Source} ({Protocol}) connected={Connected} samples={Samples} bad={Bad} reconnects={Reconnects} | published={Published} suppressed={Suppressed} dropped={Dropped}",
                        h.SourceName,
                        h.Protocol,
                        h.IsConnected,
                        h.SamplesProduced,
                        h.BadSamplesProduced,
                        h.ReconnectCount,
                        _engine.PublishedSamples,
                        _engine.DeadbandSuppressed,
                        _engine.DroppedSamples);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful stop.
        }
        finally
        {
            _watcher.Dispose();
            await _engine.StopAsync();
        }
    }
}
