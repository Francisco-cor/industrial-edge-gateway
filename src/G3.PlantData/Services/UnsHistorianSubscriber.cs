using System.Buffers;
using System.Collections.Concurrent;
using G3.Core.Models;
using G3.Historian.Oee;
using G3.Historian.Storage;
using G3.Sparkplug;
using G3.Sparkplug.Proto;
using MQTTnet;

namespace G3.PlantData.Services;

public sealed record UnsSubscriberOptions(bool Enabled, string Host, int Port, string ClientId);

/// <summary>
/// Background service subscribing to the Sparkplug B Unified Namespace (`spBv1.0/#`):
/// - Discovers metric aliases and ISA-95 paths from `DBIRTH` certificates.
/// - Persists live and historical (`is_historical = true`) `DDATA` samples idempotently to <see cref="IHistorianRepository"/>.
/// - Extracts machine state transitions and records them for OEE calculation.
/// </summary>
public sealed class UnsHistorianSubscriber : BackgroundService
{
    private sealed record DiscoveredMetric(string Isa95Path, string? Unit, string? G1AssetCode);

    private readonly UnsSubscriberOptions _options;
    private readonly IHistorianRepository _historian;
    private readonly PlantTopologyRegistry _topology;
    private readonly ILogger<UnsHistorianSubscriber> _logger;
    private readonly ConcurrentDictionary<(string DeviceTopicPrefix, ulong Alias), DiscoveredMetric> _aliases = new();
    private readonly ConcurrentDictionary<string, OeeMachineState> _lastMachineState = new(StringComparer.OrdinalIgnoreCase);

    private long _ingestedSamples;
    public long IngestedSamples => Interlocked.Read(ref _ingestedSamples);

    public UnsHistorianSubscriber(
        UnsSubscriberOptions options,
        IHistorianRepository historian,
        PlantTopologyRegistry topology,
        ILogger<UnsHistorianSubscriber> logger)
    {
        _options = options;
        _historian = historian;
        _topology = topology;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            _logger.LogInformation("UNS MQTT subscriber disabled by configuration.");
            return;
        }

        using var client = new MqttClientFactory().CreateMqttClient();
        client.ApplicationMessageReceivedAsync += e => HandleMessageAsync(e, stoppingToken);

        var mqttOptions = new MqttClientOptionsBuilder()
            .WithTcpServer(_options.Host, _options.Port)
            .WithClientId(_options.ClientId)
            .WithCleanSession()
            .Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!client.IsConnected)
                {
                    await client.ConnectAsync(mqttOptions, stoppingToken);
                    await client.SubscribeAsync("spBv1.0/#", cancellationToken: stoppingToken);
                    _logger.LogInformation("plant-data subscribed to UNS Sparkplug B broker at {Host}:{Port}.",
                        _options.Host, _options.Port);
                }

                await Task.Delay(1000, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "UNS MQTT subscriber connection error; retrying in 2s.");
                try
                {
                    await Task.Delay(2000, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task HandleMessageAsync(MqttApplicationMessageReceivedEventArgs e, CancellationToken ct)
    {
        var topic = e.ApplicationMessage.Topic;
        var parts = topic.Split('/');
        if (parts.Length < 4 || !string.Equals(parts[0], Isa95NamespaceMapper.Namespace, StringComparison.Ordinal))
        {
            return;
        }

        var messageType = parts[2];
        if (messageType is not ("DBIRTH" or "DDATA"))
        {
            return;
        }

        if (parts.Length < 5)
        {
            return;
        }

        var deviceKey = $"{parts[1]}/{parts[3]}/{parts[4]}";
        Payload payload;
        try
        {
            payload = SparkplugPayloadCodec.Decode(e.ApplicationMessage.Payload.ToArray());
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to decode Sparkplug payload on topic '{Topic}'.", topic);
            return;
        }

        var samples = new List<Sample>(payload.Metrics.Count);
        var stateEvents = new List<MachineStateEvent>();

        foreach (var metric in payload.Metrics)
        {
            var props = ExtractProperties(metric.Properties);
            props.TryGetValue("Isa95Path", out var isa95Obj);
            props.TryGetValue("Unit", out var unitObj);
            props.TryGetValue("G1AssetCode", out var assetObj);

            var isa95Path = isa95Obj as string;
            var unit = unitObj as string;
            var assetCode = assetObj as string;

            if (messageType == "DBIRTH" && metric.HasAlias && !string.IsNullOrEmpty(isa95Path))
            {
                _aliases[(deviceKey, metric.Alias)] = new DiscoveredMetric(isa95Path, unit, assetCode);
            }
            else if (string.IsNullOrEmpty(isa95Path) && metric.HasAlias &&
                     _aliases.TryGetValue((deviceKey, metric.Alias), out var discovered))
            {
                isa95Path = discovered.Isa95Path;
                unit ??= discovered.Unit;
                assetCode ??= discovered.G1AssetCode;
            }

            if (string.IsNullOrEmpty(isa95Path))
            {
                continue;
            }

            if (messageType == "DBIRTH" && metric.IsNull)
            {
                continue;
            }

            var quality = ParseQuality(props.GetValueOrDefault("Quality") as string);
            var sourceTs = metric.HasTimestamp
                ? DateTimeOffset.FromUnixTimeMilliseconds(unchecked((long)metric.Timestamp))
                : DateTimeOffset.UtcNow;
            var serverTs = props.TryGetValue("ServerTimestamp", out var srvObj) && srvObj is long srvMs
                ? DateTimeOffset.FromUnixTimeMilliseconds(srvMs)
                : DateTimeOffset.UtcNow;
            var tagSeq = props.TryGetValue("TagSeq", out var seqObj) && seqObj is long seqVal
                ? seqVal
                : (long)payload.Seq;

            var value = ExtractMetricValue(metric);

            samples.Add(new Sample
            {
                TagPath = isa95Path,
                Value = value,
                Quality = quality,
                SourceTimestamp = sourceTs,
                ServerTimestamp = serverTs,
                Seq = tagSeq,
                Unit = unit,
                G1AssetCode = assetCode,
                IsHistorical = metric.IsHistorical
            });

            // Track machine state transitions when a state tag updates
            var binding = _topology.FindByStateTag(isa95Path);
            if (binding is not null && quality != SampleQuality.Bad)
            {
                var parsedState = MachineStateResolver.ParseStateTagValue(value);
                var prevExists = _lastMachineState.TryGetValue(binding.Profile.MachineId, out var prevState);
                if (!prevExists || prevState != parsedState || metric.IsHistorical)
                {
                    if (!metric.IsHistorical)
                    {
                        _lastMachineState[binding.Profile.MachineId] = parsedState;
                    }

                    stateEvents.Add(new MachineStateEvent(
                        binding.Profile.MachineId,
                        binding.Profile.LineId,
                        parsedState,
                        sourceTs));
                }
            }
        }

        if (samples.Count > 0)
        {
            var inserted = await _historian.WriteSamplesAsync(samples, ct);
            Interlocked.Add(ref _ingestedSamples, inserted);
        }

        if (stateEvents.Count > 0)
        {
            await _historian.WriteStateEventsAsync(stateEvents, ct);
        }
    }

    private static Dictionary<string, object?> ExtractProperties(Payload.Types.PropertySet? set)
    {
        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (set is null)
        {
            return map;
        }

        var count = Math.Min(set.Keys.Count, set.Values.Count);
        for (var i = 0; i < count; i++)
        {
            var v = set.Values[i];
            map[set.Keys[i]] = v.ValueCase switch
            {
                Payload.Types.PropertyValue.ValueOneofCase.StringValue => v.StringValue,
                Payload.Types.PropertyValue.ValueOneofCase.LongValue => unchecked((long)v.LongValue),
                Payload.Types.PropertyValue.ValueOneofCase.IntValue => unchecked((int)v.IntValue),
                Payload.Types.PropertyValue.ValueOneofCase.DoubleValue => v.DoubleValue,
                Payload.Types.PropertyValue.ValueOneofCase.FloatValue => v.FloatValue,
                Payload.Types.PropertyValue.ValueOneofCase.BooleanValue => v.BooleanValue,
                _ => null
            };
        }

        return map;
    }

    private static object? ExtractMetricValue(Payload.Types.Metric m) =>
        m.IsNull
            ? null
            : m.ValueCase switch
            {
                Payload.Types.Metric.ValueOneofCase.DoubleValue => m.DoubleValue,
                Payload.Types.Metric.ValueOneofCase.FloatValue => m.FloatValue,
                Payload.Types.Metric.ValueOneofCase.IntValue => unchecked((int)m.IntValue),
                Payload.Types.Metric.ValueOneofCase.LongValue => unchecked((long)m.LongValue),
                Payload.Types.Metric.ValueOneofCase.BooleanValue => m.BooleanValue,
                Payload.Types.Metric.ValueOneofCase.StringValue => m.StringValue,
                _ => null
            };

    private static SampleQuality ParseQuality(string? q) =>
        q?.ToUpperInvariant() switch
        {
            "GOOD" => SampleQuality.Good,
            "UNCERTAIN" => SampleQuality.Uncertain,
            "BAD" => SampleQuality.Bad,
            _ => SampleQuality.Good
        };
}
