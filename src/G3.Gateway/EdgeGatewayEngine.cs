using System.Threading.Channels;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Core.Pipeline;
using G3.Drivers.Modbus;
using G3.Drivers.OpcUa;
using G3.Mqtt;
using G3.Sparkplug;
using G3.StoreAndForward;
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
/// Core edge gateway orchestrator (F1 + F2):
/// - Maintains one isolated worker per configured ITagSource feeding a bounded Channel&lt;Sample&gt;.
/// - Processes scaling, deadband, priorities, and per-tag sequence numbers.
/// - Supports both F1 JSON MQTT and F2 Sparkplug B Protobuf UNS.
/// - Optional SQLite WAL store-and-forward guarantees 0 sample loss during network outages,
///   strict per-tag ordering, `is_historical = true` on drained samples, and rate-limited draining.
/// - Supports hot-reloading gateway.yaml without restarting the service.
/// </summary>
public sealed class EdgeGatewayEngine : IAsyncDisposable
{
    private readonly ITagSourceFactory _sourceFactory;
    private readonly Func<GatewayConfig, IMqttPublisher> _publisherFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<EdgeGatewayEngine> _logger;
    private readonly SampleProcessor _processor;
    private readonly Channel<Sample> _channel;
    private readonly Lock _reloadLock = new();

    private GatewayConfig _activeConfig;
    private CancellationTokenSource? _engineCts;
    private CancellationTokenSource? _sourcesCts;
    private List<(ITagSource Source, Task Worker)> _sourceWorkers = [];
    private IMqttPublisher? _publisher;
    private SqliteSampleStore? _store;
    private StoreAndForwardDrainer? _drainer;
    private Task? _publisherLoop;
    private Task? _drainLoop;
    private long _droppedSamples;
    private long _deadbandSuppressed;

    public long DroppedSamples => Interlocked.Read(ref _droppedSamples);
    public long DeadbandSuppressed => Interlocked.Read(ref _deadbandSuppressed);
    public long PublishedSamples => _publisher?.PublishedCount ?? 0;
    public IMqttPublisher? Publisher => _publisher;
    public SqliteSampleStore? Store => _store;

    public EdgeGatewayEngine(
        GatewayConfig initialConfig,
        ITagSourceFactory sourceFactory,
        Func<MqttConfig, IMqttPublisher> publisherFactory,
        ILogger<EdgeGatewayEngine> logger)
        : this(
            initialConfig,
            sourceFactory,
            cfg => publisherFactory(cfg.Mqtt),
            Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
            logger)
    {
    }

    public EdgeGatewayEngine(
        GatewayConfig initialConfig,
        ITagSourceFactory sourceFactory,
        Func<GatewayConfig, IMqttPublisher> publisherFactory,
        ILoggerFactory loggerFactory,
        ILogger<EdgeGatewayEngine>? logger = null)
    {
        _activeConfig = initialConfig;
        _sourceFactory = sourceFactory;
        _publisherFactory = publisherFactory;
        _loggerFactory = loggerFactory;
        _logger = logger ?? loggerFactory.CreateLogger<EdgeGatewayEngine>();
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

    public static IMqttPublisher CreateDefaultPublisher(GatewayConfig config, ILoggerFactory loggerFactory)
    {
        if (string.Equals(config.Mqtt.Protocol, "sparkplugb", StringComparison.OrdinalIgnoreCase))
        {
            return new SparkplugEdgeNodePublisher(
                config.Mqtt,
                config.Sparkplug,
                config.Tags,
                loggerFactory.CreateLogger<SparkplugEdgeNodePublisher>());
        }

        return new MqttJsonPublisher(config.Mqtt, loggerFactory.CreateLogger<MqttJsonPublisher>());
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
        _publisher = _publisherFactory(_activeConfig);

        if (_activeConfig.StoreAndForward.Enabled)
        {
            _store = new SqliteSampleStore(
                _activeConfig.StoreAndForward,
                _loggerFactory.CreateLogger<SqliteSampleStore>());
            _drainer = new StoreAndForwardDrainer(
                _store,
                _activeConfig.StoreAndForward,
                _loggerFactory.CreateLogger<StoreAndForwardDrainer>());

            _store.DiskPolicyEvictionOccurred += metrics =>
            {
                if (_publisher is not null)
                {
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            await _publisher.PublishGatewayDiagnosticAsync(
                                "StoreAndForward/DiskEvictions",
                                metrics.EvictedTotal + metrics.IncomingDroppedTotal,
                                CancellationToken.None);
                        }
                        catch
                        {
                            // Best-effort diagnostic emission.
                        }
                    }, CancellationToken.None);
                }
            };

            _drainLoop = Task.Run(() => RunStoreAndForwardLoopAsync(_engineCts.Token), CancellationToken.None);
        }

        _publisherLoop = Task.Run(() => RunPublisherLoopAsync(_engineCts.Token), CancellationToken.None);
        StartSourceWorkers(_activeConfig, _engineCts.Token);

        _logger.LogInformation(
            "EdgeGateway '{GatewayId}' started: protocol={Protocol}, storeAndForward={Saf}, sources={Sources}, tags={Tags}, channelCapacity={Capacity}.",
            _activeConfig.GatewayId,
            _activeConfig.Mqtt.Protocol,
            _activeConfig.StoreAndForward.Enabled,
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
        if (_publisher is not null)
        {
            await _publisher.UpdateCatalogAsync(newConfig.Tags, _engineCts.Token);
        }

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

        if (_drainLoop is not null)
        {
            try
            {
                await _drainLoop;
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

        if (_store is not null)
        {
            await _store.DisposeAsync();
            _store = null;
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
        const int maxWaveSize = 64;
        var reconnectDelay = TimeSpan.FromMilliseconds(Math.Max(200, _activeConfig.Mqtt.ReconnectDelayMs));
        var wave = new List<Sample>(maxWaveSize);
        var waveTags = new HashSet<string>(StringComparer.Ordinal);

        while (await _channel.Reader.WaitToReadAsync(ct))
        {
            wave.Clear();
            waveTags.Clear();

            // Drain up to maxWaveSize distinct-tag samples while preserving strict FIFO order per tag.
            while (wave.Count < maxWaveSize && _channel.Reader.TryPeek(out var peeked))
            {
                if (_store is null && waveTags.Contains(peeked.TagPath))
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

            // F2 Store-and-Forward mode: never lose a sample and preserve strict per-tag ordering.
            if (_store is not null)
            {
                var canSendLiveDirectly = _publisher is { IsReadyToPublish: true } && _store.QueuedCount == 0;
                if (canSendLiveDirectly)
                {
                    try
                    {
                        await _publisher!.PublishBatchAsync(wave, ct);
                        continue;
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        await _store.EnqueueBatchAsync(wave, CancellationToken.None);
                        return;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex,
                            "Live MQTT publish failed for {Count} samples; persisting to SQLite store-and-forward.",
                            wave.Count);
                    }
                }

                await _store.EnqueueBatchAsync(wave, ct);
                continue;
            }

            // F1 Direct mode (no disk store-and-forward): pipeline QoS 1 publishes with distinct tags.
            if (wave.Count == 1)
            {
                await PublishWithRetryAsync(wave[0], reconnectDelay, ct);
            }
            else if (_publisher is SparkplugEdgeNodePublisher)
            {
                await PublishBatchWithRetryAsync(wave, reconnectDelay, ct);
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

    private async Task RunStoreAndForwardLoopAsync(CancellationToken ct)
    {
        var reconnectDelay = TimeSpan.FromMilliseconds(Math.Max(150, _activeConfig.Mqtt.ReconnectDelayMs));

        while (!ct.IsCancellationRequested)
        {
            if (_publisher is null || _store is null || _drainer is null)
            {
                return;
            }

            try
            {
                if (!_publisher.IsConnected)
                {
                    await _publisher.ConnectAsync(ct);
                }

                if (_publisher.IsReadyToPublish && _store.QueuedCount > 0)
                {
                    var drained = await _drainer.DrainOnceAsync(_publisher, ct);
                    if (drained > 0)
                    {
                        continue;
                    }
                }

                await Task.Delay(50, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Store-and-forward broker connect/drain failed (queued={Queued}); retrying in {DelayMs} ms.",
                    _store.QueuedCount, reconnectDelay.TotalMilliseconds);
                try
                {
                    await Task.Delay(reconnectDelay, ct);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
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
                    if (!_publisher.IsConnected)
                    {
                        await _publisher.ConnectAsync(ct);
                    }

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

    private async Task PublishBatchWithRetryAsync(List<Sample> batch, TimeSpan reconnectDelay, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (_publisher is not null)
                {
                    if (!_publisher.IsConnected)
                    {
                        await _publisher.ConnectAsync(ct);
                    }

                    await _publisher.PublishBatchAsync(batch, ct);
                }

                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "MQTT batch publish failed ({Count} samples); retrying in {DelayMs} ms.",
                    batch.Count, reconnectDelay.TotalMilliseconds);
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
            cfg => EdgeGatewayEngine.CreateDefaultPublisher(cfg, _loggerFactory),
            _loggerFactory);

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
                var safQueued = _engine.Store?.QueuedCount ?? 0;
                var safEvicted = _engine.Store?.EvictedTotal ?? 0;

                foreach (var h in health)
                {
                    _logger.LogInformation(
                        "[Health] source={Source} ({Protocol}) connected={Connected} samples={Samples} bad={Bad} reconnects={Reconnects} | published={Published} safQueued={SafQueued} safEvicted={SafEvicted} dropped={Dropped}",
                        h.SourceName,
                        h.Protocol,
                        h.IsConnected,
                        h.SamplesProduced,
                        h.BadSamplesProduced,
                        h.ReconnectCount,
                        _engine.PublishedSamples,
                        safQueued,
                        safEvicted,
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
