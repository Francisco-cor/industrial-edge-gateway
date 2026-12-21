using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace G3.Sparkplug;

public enum EdgeNodeLifecycleState
{
    Disconnected = 0,
    ConnectedWaitingPrimaryHost = 1,
    BirthPublished = 2
}

/// <summary>
/// Eclipse Sparkplug B v3.0 Edge Node publisher (ADR-305 / ADR-306):
/// - Registers `NDEATH` with current `bdSeq` as MQTT Last Will (LWT).
/// - Enforces Birth-before-Data (`NBIRTH` seq=0 + `DBIRTH` per ISA-95 cell before any `DDATA`).
/// - Handles `NCMD` `Node Control/Rebirth` on demand.
/// - Tracks Primary Host `STATE` (`ONLINE` / `OFFLINE`) when `PrimaryHostId` is configured.
/// - Tracks monotonic `seq` (0..255) and `bdSeq` (0..255).
/// </summary>
public sealed class SparkplugEdgeNodePublisher : IMqttPublisher
{
    private sealed record MetricCatalogEntry(
        TagDefinition Tag,
        Isa95SparkplugAddress Address,
        ulong Alias);

    private readonly MqttConfig _mqttConfig;
    private readonly SparkplugConfig _sparkplugConfig;
    private readonly ILogger<SparkplugEdgeNodePublisher> _logger;
    private readonly IMqttClient _client;
    private readonly SemaphoreSlim _stateLock = new(1, 1);
    private readonly ConcurrentDictionary<string, Sample> _lastKnownSamples = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> _nodeDiagnostics = new(StringComparer.Ordinal);

    private Dictionary<string, MetricCatalogEntry> _catalogByTagPath = new(StringComparer.Ordinal);
    private Dictionary<string, List<MetricCatalogEntry>> _catalogByDevice = new(StringComparer.Ordinal);
    private string _groupId;
    private string _edgeNodeId;
    private EdgeNodeLifecycleState _lifecycleState = EdgeNodeLifecycleState.Disconnected;
    private long _bdSeq = -1;
    private ulong _seq;
    private bool _primaryHostOnline;
    private long _publishedCount;
    private long _rebirthCount;

    public string GroupId => _groupId;
    public string EdgeNodeId => _edgeNodeId;
    public long CurrentBdSeq => Interlocked.Read(ref _bdSeq);
    public EdgeNodeLifecycleState LifecycleState => _lifecycleState;
    public bool IsConnected => _client.IsConnected;
    public bool IsReadyToPublish => _client.IsConnected && _lifecycleState == EdgeNodeLifecycleState.BirthPublished;
    public long PublishedCount => Interlocked.Read(ref _publishedCount);
    public long RebirthCount => Interlocked.Read(ref _rebirthCount);

    public SparkplugEdgeNodePublisher(
        MqttConfig mqttConfig,
        SparkplugConfig sparkplugConfig,
        IReadOnlyList<TagDefinition> initialTags,
        ILogger<SparkplugEdgeNodePublisher> logger)
    {
        _mqttConfig = mqttConfig;
        _sparkplugConfig = sparkplugConfig;
        _logger = logger;
        _primaryHostOnline = string.IsNullOrWhiteSpace(sparkplugConfig.PrimaryHostId);

        RebuildCatalog(initialTags);
        _groupId = sparkplugConfig.GroupId ?? DeriveDefaultGroupId(initialTags);
        _edgeNodeId = sparkplugConfig.EdgeNodeId ?? DeriveDefaultEdgeNodeId(initialTags);

        _nodeDiagnostics["StoreAndForward/QueueDepth"] = 0;
        _nodeDiagnostics["StoreAndForward/DiskEvictions"] = 0;
        _nodeDiagnostics["StoreAndForward/DiskBytes"] = 0;

        _client = new MqttClientFactory().CreateMqttClient();
        _client.ApplicationMessageReceivedAsync += OnIncomingMqttMessageAsync;
        _client.DisconnectedAsync += OnDisconnectedAsync;
    }

    public async Task ConnectAsync(CancellationToken cancellationToken)
    {
        await _stateLock.WaitAsync(cancellationToken);
        try
        {
            if (_client.IsConnected)
            {
                if (_lifecycleState == EdgeNodeLifecycleState.ConnectedWaitingPrimaryHost && _primaryHostOnline)
                {
                    await PublishBirthCertificatesLockedAsync(cancellationToken);
                }

                return;
            }

            var nextBdSeq = (_bdSeq + 1) % 256;
            var ndeathTopic = Isa95NamespaceMapper.NodeDeathTopic(_groupId, _edgeNodeId);
            var ndeathPayload = SparkplugPayloadCodec.EncodeNodeDeath(nextBdSeq, DateTimeOffset.UtcNow);

            var options = new MqttClientOptionsBuilder()
                .WithTcpServer(_mqttConfig.Host, _mqttConfig.Port)
                .WithClientId(_mqttConfig.ClientId)
                .WithCleanSession()
                .WithKeepAlivePeriod(TimeSpan.FromSeconds(5))
                .WithWillTopic(ndeathTopic)
                .WithWillPayload(ndeathPayload)
                .WithWillQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithWillRetain(false)
                .Build();

            await _client.ConnectAsync(options, cancellationToken);
            _bdSeq = nextBdSeq;
            _lifecycleState = EdgeNodeLifecycleState.ConnectedWaitingPrimaryHost;

            // Subscribe to NCMD (rebirth commands)
            var ncmdTopic = Isa95NamespaceMapper.NodeCommandTopic(_groupId, _edgeNodeId);
            await _client.SubscribeAsync(
                new MqttTopicFilterBuilder()
                    .WithTopic(ncmdTopic)
                    .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            // Subscribe to Primary Host STATE if configured
            if (!string.IsNullOrWhiteSpace(_sparkplugConfig.PrimaryHostId))
            {
                var stateTopic = Isa95NamespaceMapper.PrimaryHostStateTopic(_sparkplugConfig.PrimaryHostId);
                await _client.SubscribeAsync(
                    new MqttTopicFilterBuilder()
                        .WithTopic(stateTopic)
                        .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                        .Build(),
                    cancellationToken);
            }

            if (_primaryHostOnline)
            {
                await PublishBirthCertificatesLockedAsync(cancellationToken);
            }
            else
            {
                _logger.LogInformation(
                    "Sparkplug Edge Node '{Group}/{Node}' connected (bdSeq={BdSeq}) and waiting for Primary Host '{Host}' STATE=ONLINE.",
                    _groupId, _edgeNodeId, _bdSeq, _sparkplugConfig.PrimaryHostId);
            }
        }
        finally
        {
            _stateLock.Release();
        }
    }

    public Task PublishAsync(Sample sample, CancellationToken cancellationToken) =>
        PublishBatchAsync([sample], cancellationToken);

    public async Task PublishBatchAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken)
    {
        if (samples.Count == 0)
        {
            return;
        }

        await _stateLock.WaitAsync(cancellationToken);
        try
        {
            if (!_client.IsConnected)
            {
                throw new InvalidOperationException("Sparkplug Edge Node is disconnected from MQTT broker.");
            }

            if (_lifecycleState != EdgeNodeLifecycleState.BirthPublished)
            {
                throw new InvalidOperationException(
                    $"Sparkplug Birth-before-Data invariant: cannot publish DDATA while state is {_lifecycleState}.");
            }

            // Group incoming samples by ISA-95 cell (Sparkplug Device ID), preserving per-tag order within each device.
            var byDevice = new Dictionary<string, List<(Sample Sample, TagDefinition? Tag, string MetricName, ulong Alias)>>(StringComparer.Ordinal);
            foreach (var sample in samples)
            {
                _lastKnownSamples[sample.TagPath] = sample;

                string deviceId;
                string metricName;
                ulong alias = 0;
                TagDefinition? tagDef = null;

                if (_catalogByTagPath.TryGetValue(sample.TagPath, out var entry))
                {
                    deviceId = entry.Address.DeviceId;
                    metricName = entry.Address.MetricName;
                    alias = entry.Alias;
                    tagDef = entry.Tag;
                }
                else
                {
                    var parsed = Isa95NamespaceMapper.Parse(sample.TagPath);
                    deviceId = parsed.DeviceId;
                    metricName = parsed.MetricName;
                }

                if (!byDevice.TryGetValue(deviceId, out var list))
                {
                    list = [];
                    byDevice[deviceId] = list;
                }

                list.Add((sample, tagDef, metricName, alias));
            }

            foreach (var (deviceId, items) in byDevice)
            {
                var seq = NextSeqLocked();
                var topic = Isa95NamespaceMapper.DeviceDataTopic(_groupId, _edgeNodeId, deviceId);
                var payload = SparkplugPayloadCodec.EncodeDeviceData(
                    seq,
                    DateTimeOffset.UtcNow,
                    items,
                    _sparkplugConfig.UseAliases);

                await PublishRawAsync(topic, payload, cancellationToken);
                Interlocked.Add(ref _publishedCount, items.Count);
            }
        }
        finally
        {
            _stateLock.Release();
        }
    }

    public async Task UpdateCatalogAsync(IReadOnlyList<TagDefinition> tags, CancellationToken cancellationToken)
    {
        await _stateLock.WaitAsync(cancellationToken);
        try
        {
            RebuildCatalog(tags);
            if (_client.IsConnected && _primaryHostOnline)
            {
                await PublishBirthCertificatesLockedAsync(cancellationToken);
            }
        }
        finally
        {
            _stateLock.Release();
        }
    }

    public async Task PublishGatewayDiagnosticAsync(string metricName, long value, CancellationToken cancellationToken)
    {
        _nodeDiagnostics[metricName] = value;

        await _stateLock.WaitAsync(cancellationToken);
        try
        {
            if (!_client.IsConnected || _lifecycleState != EdgeNodeLifecycleState.BirthPublished)
            {
                return;
            }

            var seq = NextSeqLocked();
            var topic = Isa95NamespaceMapper.NodeDataTopic(_groupId, _edgeNodeId);
            var payload = SparkplugPayloadCodec.EncodeNodeData(seq, DateTimeOffset.UtcNow, metricName, value);
            await PublishRawAsync(topic, payload, cancellationToken);
        }
        finally
        {
            _stateLock.Release();
        }
    }

    public async Task TriggerRebirthAsync(CancellationToken cancellationToken = default)
    {
        await _stateLock.WaitAsync(cancellationToken);
        try
        {
            if (!_client.IsConnected || !_primaryHostOnline)
            {
                return;
            }

            Interlocked.Increment(ref _rebirthCount);
            await PublishBirthCertificatesLockedAsync(cancellationToken);
        }
        finally
        {
            _stateLock.Release();
        }
    }

    private async Task PublishBirthCertificatesLockedAsync(CancellationToken ct)
    {
        // Sparkplug B spec: NBIRTH always resets seq = 0 and carries the session bdSeq.
        _seq = 0;
        var now = DateTimeOffset.UtcNow;
        var nbirthTopic = Isa95NamespaceMapper.NodeBirthTopic(_groupId, _edgeNodeId);
        var nbirthPayload = SparkplugPayloadCodec.EncodeNodeBirth(_bdSeq, now, _nodeDiagnostics);
        await PublishRawAsync(nbirthTopic, nbirthPayload, ct);

        foreach (var (deviceId, entries) in _catalogByDevice.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            var seq = NextSeqLocked();
            var dbirthTopic = Isa95NamespaceMapper.DeviceBirthTopic(_groupId, _edgeNodeId, deviceId);
            var metrics = entries
                .Select(e => (e.Tag, e.Address.MetricName, e.Alias, _lastKnownSamples.GetValueOrDefault(e.Tag.Path)))
                .ToList();
            var dbirthPayload = SparkplugPayloadCodec.EncodeDeviceBirth(seq, now, metrics);
            await PublishRawAsync(dbirthTopic, dbirthPayload, ct);
        }

        _lifecycleState = EdgeNodeLifecycleState.BirthPublished;
        _logger.LogInformation(
            "Published Sparkplug NBIRTH + {DeviceCount} DBIRTH certificates for '{Group}/{Node}' (bdSeq={BdSeq}).",
            _catalogByDevice.Count, _groupId, _edgeNodeId, _bdSeq);
    }

    private async Task OnIncomingMqttMessageAsync(MqttApplicationMessageReceivedEventArgs e)
    {
        var topic = e.ApplicationMessage.Topic;

        if (!string.IsNullOrWhiteSpace(_sparkplugConfig.PrimaryHostId) &&
            string.Equals(topic, Isa95NamespaceMapper.PrimaryHostStateTopic(_sparkplugConfig.PrimaryHostId), StringComparison.Ordinal))
        {
            var text = Encoding.UTF8.GetString(e.ApplicationMessage.Payload.ToArray());
            var state = SparkplugPayloadCodec.ParsePrimaryHostState(text);
            if (state is null)
            {
                return;
            }

            await _stateLock.WaitAsync();
            try
            {
                var wasOnline = _primaryHostOnline;
                _primaryHostOnline = state.IsOnline;

                if (state.IsOnline && (!wasOnline || _lifecycleState != EdgeNodeLifecycleState.BirthPublished))
                {
                    _logger.LogInformation("Primary Host '{Host}' transitioned to ONLINE; publishing Sparkplug BIRTH certificates.",
                        _sparkplugConfig.PrimaryHostId);
                    if (_client.IsConnected)
                    {
                        await PublishBirthCertificatesLockedAsync(CancellationToken.None);
                    }
                }
                else if (!state.IsOnline)
                {
                    _logger.LogWarning("Primary Host '{Host}' transitioned to OFFLINE; pausing live publishing (buffering to store-and-forward).",
                        _sparkplugConfig.PrimaryHostId);
                    _lifecycleState = EdgeNodeLifecycleState.ConnectedWaitingPrimaryHost;
                }
            }
            finally
            {
                _stateLock.Release();
            }

            return;
        }

        if (string.Equals(topic, Isa95NamespaceMapper.NodeCommandTopic(_groupId, _edgeNodeId), StringComparison.Ordinal))
        {
            try
            {
                var payload = SparkplugPayloadCodec.Decode(e.ApplicationMessage.Payload.ToArray());
                if (SparkplugPayloadCodec.IsRebirthRequested(payload))
                {
                    _logger.LogInformation("Received Sparkplug NCMD Rebirth request for '{Group}/{Node}'.", _groupId, _edgeNodeId);
                    await TriggerRebirthAsync(CancellationToken.None);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to decode Sparkplug NCMD payload on topic '{Topic}'.", topic);
            }
        }
    }

    private Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs e)
    {
        _lifecycleState = EdgeNodeLifecycleState.Disconnected;
        return Task.CompletedTask;
    }

    private ulong NextSeqLocked()
    {
        _seq = (_seq + 1) % 256;
        return _seq;
    }

    private async Task PublishRawAsync(string topic, byte[] payload, CancellationToken ct)
    {
        var qos = _mqttConfig.QualityOfService == 1
            ? MqttQualityOfServiceLevel.AtLeastOnce
            : MqttQualityOfServiceLevel.AtMostOnce;

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(qos)
            .Build();

        await _client.PublishAsync(message, ct);
    }

    private void RebuildCatalog(IReadOnlyList<TagDefinition> tags)
    {
        var byPath = new Dictionary<string, MetricCatalogEntry>(StringComparer.Ordinal);
        var byDevice = new Dictionary<string, List<MetricCatalogEntry>>(StringComparer.Ordinal);
        ulong alias = 1;

        foreach (var tag in tags.OrderBy(t => t.Path, StringComparer.Ordinal))
        {
            var address = Isa95NamespaceMapper.Parse(tag.Path);
            var entry = new MetricCatalogEntry(tag, address, alias++);
            byPath[tag.Path] = entry;

            if (!byDevice.TryGetValue(address.DeviceId, out var list))
            {
                list = [];
                byDevice[address.DeviceId] = list;
            }

            list.Add(entry);
        }

        _catalogByTagPath = byPath;
        _catalogByDevice = byDevice;
    }

    private static string DeriveDefaultGroupId(IReadOnlyList<TagDefinition> tags) =>
        tags.Count > 0 ? Isa95NamespaceMapper.Parse(tags[0].Path).GroupId : "g3.default.area";

    private static string DeriveDefaultEdgeNodeId(IReadOnlyList<TagDefinition> tags) =>
        tags.Count > 0 ? Isa95NamespaceMapper.Parse(tags[0].Path).EdgeNodeId : "line1";

    public async ValueTask DisposeAsync()
    {
        await _stateLock.WaitAsync();
        try
        {
            if (_client.IsConnected)
            {
                try
                {
                    // Clean shutdown: publish explicit NDEATH with matching bdSeq before disconnecting
                    var ndeathTopic = Isa95NamespaceMapper.NodeDeathTopic(_groupId, _edgeNodeId);
                    var ndeathPayload = SparkplugPayloadCodec.EncodeNodeDeath(_bdSeq, DateTimeOffset.UtcNow);
                    await PublishRawAsync(ndeathTopic, ndeathPayload, CancellationToken.None);
                    await _client.DisconnectAsync();
                }
                catch
                {
                    // Ignore disconnect errors during teardown.
                }
            }

            _lifecycleState = EdgeNodeLifecycleState.Disconnected;
        }
        finally
        {
            _stateLock.Release();
            _client.Dispose();
            _stateLock.Dispose();
        }
    }
}
