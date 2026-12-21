using System.Globalization;
using System.Text.Json;
using G3.Core.Models;
using G3.Sparkplug.Proto;
using Google.Protobuf;

namespace G3.Sparkplug;

/// <summary>
/// Official Eclipse Sparkplug B v3.0 DataType enumeration values.
/// </summary>
public static class SparkplugDataType
{
    public const uint Int8 = 1;
    public const uint Int16 = 2;
    public const uint Int32 = 3;
    public const uint Int64 = 4;
    public const uint UInt8 = 5;
    public const uint UInt16 = 6;
    public const uint UInt32 = 7;
    public const uint UInt64 = 8;
    public const uint Float = 9;
    public const uint Double = 10;
    public const uint Boolean = 11;
    public const uint String = 12;
    public const uint DateTime = 13;

    public static uint FromTagDataType(TagDataType type) =>
        type switch
        {
            TagDataType.Int16 => Int16,
            TagDataType.UInt16 => UInt16,
            TagDataType.Int32 => Int32,
            TagDataType.UInt32 => UInt32,
            TagDataType.Float32 => Float,
            TagDataType.Float64 => Double,
            TagDataType.Boolean => Boolean,
            TagDataType.String => String,
            _ => Double
        };
}

public sealed record PrimaryHostState(bool IsOnline, ulong TimestampMs);

/// <summary>
/// Encodes and decodes Eclipse Sparkplug B v3.0 Protobuf payloads (`NBIRTH`, `NDEATH`, `DBIRTH`, `DDATA`, `NDATA`, `NCMD`)
/// and Primary Host `STATE` payloads (both v3.0 JSON and v2.2 plain text).
/// </summary>
public static class SparkplugPayloadCodec
{
    public const string BdSeqMetricName = "bdSeq";
    public const string NodeRebirthMetricName = "Node Control/Rebirth";

    public static byte[] EncodeNodeDeath(long bdSeq, DateTimeOffset timestamp)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload
        {
            Timestamp = tsMs
        };

        payload.Metrics.Add(new Payload.Types.Metric
        {
            Name = BdSeqMetricName,
            Timestamp = tsMs,
            Datatype = SparkplugDataType.Int64,
            LongValue = unchecked((ulong)bdSeq)
        });

        return payload.ToByteArray();
    }

    public static byte[] EncodeNodeBirth(
        long bdSeq,
        DateTimeOffset timestamp,
        IReadOnlyDictionary<string, long>? nodeDiagnostics = null)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload
        {
            Timestamp = tsMs,
            Seq = 0 // Sparkplug spec: NBIRTH MUST ALWAYS have seq = 0
        };

        payload.Metrics.Add(new Payload.Types.Metric
        {
            Name = BdSeqMetricName,
            Timestamp = tsMs,
            Datatype = SparkplugDataType.Int64,
            LongValue = unchecked((ulong)bdSeq)
        });

        payload.Metrics.Add(new Payload.Types.Metric
        {
            Name = NodeRebirthMetricName,
            Timestamp = tsMs,
            Datatype = SparkplugDataType.Boolean,
            BooleanValue = false
        });

        if (nodeDiagnostics is not null)
        {
            foreach (var (name, val) in nodeDiagnostics)
            {
                payload.Metrics.Add(new Payload.Types.Metric
                {
                    Name = name,
                    Timestamp = tsMs,
                    Datatype = SparkplugDataType.Int64,
                    LongValue = unchecked((ulong)val)
                });
            }
        }

        return payload.ToByteArray();
    }

    public static byte[] EncodeNodeData(
        ulong seq,
        DateTimeOffset timestamp,
        string metricName,
        long value)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload
        {
            Timestamp = tsMs,
            Seq = seq
        };

        payload.Metrics.Add(new Payload.Types.Metric
        {
            Name = metricName,
            Timestamp = tsMs,
            Datatype = SparkplugDataType.Int64,
            LongValue = unchecked((ulong)value)
        });

        return payload.ToByteArray();
    }

    public static byte[] EncodeRebirthCommand(DateTimeOffset timestamp)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload { Timestamp = tsMs };
        payload.Metrics.Add(new Payload.Types.Metric
        {
            Name = NodeRebirthMetricName,
            Timestamp = tsMs,
            Datatype = SparkplugDataType.Boolean,
            BooleanValue = true
        });
        return payload.ToByteArray();
    }

    public static byte[] EncodeDeviceBirth(
        ulong seq,
        DateTimeOffset timestamp,
        IReadOnlyList<(TagDefinition Tag, string MetricName, ulong Alias, Sample? LastKnown)> metrics)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload
        {
            Timestamp = tsMs,
            Seq = seq
        };

        foreach (var (tag, metricName, alias, lastKnown) in metrics)
        {
            var dt = ResolveSparkplugDataType(tag);
            var metric = new Payload.Types.Metric
            {
                Name = metricName,
                Alias = alias,
                Timestamp = lastKnown is not null ? (ulong)lastKnown.SourceTimestamp.ToUnixTimeMilliseconds() : tsMs,
                Datatype = dt,
                IsHistorical = false
            };

            if (lastKnown?.Value is null || lastKnown.Quality == SampleQuality.Bad)
            {
                metric.IsNull = true;
            }
            else
            {
                SetMetricValue(metric, dt, lastKnown.Value);
            }

            metric.Properties = BuildPropertySet(
                quality: lastKnown?.Quality ?? SampleQuality.Uncertain,
                unit: tag.Unit,
                g1AssetCode: tag.G1AssetCode,
                serverTimestampMs: lastKnown?.ServerTimestamp.ToUnixTimeMilliseconds() ?? timestamp.ToUnixTimeMilliseconds(),
                tagSeq: lastKnown?.Seq ?? 0,
                isa95Path: tag.Path);

            payload.Metrics.Add(metric);
        }

        return payload.ToByteArray();
    }

    public static byte[] EncodeDeviceData(
        ulong seq,
        DateTimeOffset timestamp,
        IReadOnlyList<(Sample Sample, TagDefinition? Tag, string MetricName, ulong Alias)> items,
        bool useAliases)
    {
        var tsMs = (ulong)timestamp.ToUnixTimeMilliseconds();
        var payload = new Payload
        {
            Timestamp = tsMs,
            Seq = seq
        };

        foreach (var (sample, tag, metricName, alias) in items)
        {
            var dt = tag is not null ? ResolveSparkplugDataType(tag) : InferDataType(sample.Value);
            var metric = new Payload.Types.Metric
            {
                Timestamp = (ulong)sample.SourceTimestamp.ToUnixTimeMilliseconds(),
                Datatype = dt,
                IsHistorical = sample.IsHistorical
            };

            if (useAliases && alias > 0)
            {
                metric.Alias = alias;
            }
            else
            {
                metric.Name = metricName;
            }

            if (sample.Value is null || sample.Quality == SampleQuality.Bad)
            {
                metric.IsNull = true;
            }
            else
            {
                SetMetricValue(metric, dt, sample.Value);
            }

            metric.Properties = BuildPropertySet(
                quality: sample.Quality,
                unit: sample.Unit ?? tag?.Unit,
                g1AssetCode: sample.G1AssetCode ?? tag?.G1AssetCode,
                serverTimestampMs: sample.ServerTimestamp.ToUnixTimeMilliseconds(),
                tagSeq: sample.Seq,
                isa95Path: sample.TagPath);

            payload.Metrics.Add(metric);
        }

        return payload.ToByteArray();
    }

    public static Payload Decode(ReadOnlySpan<byte> bytes) => Payload.Parser.ParseFrom(bytes);

    public static bool IsRebirthRequested(Payload ncmdPayload)
    {
        foreach (var metric in ncmdPayload.Metrics)
        {
            if (string.Equals(metric.Name, NodeRebirthMetricName, StringComparison.OrdinalIgnoreCase) &&
                metric.ValueCase == Payload.Types.Metric.ValueOneofCase.BooleanValue &&
                metric.BooleanValue)
            {
                return true;
            }
        }

        return false;
    }

    public static PrimaryHostState? ParsePrimaryHostState(string payloadText)
    {
        if (string.IsNullOrWhiteSpace(payloadText))
        {
            return null;
        }

        var trimmed = payloadText.Trim();

        // Sparkplug 2.2 compatibility ("ONLINE" / "OFFLINE")
        if (string.Equals(trimmed, "ONLINE", StringComparison.OrdinalIgnoreCase))
        {
            return new PrimaryHostState(true, (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        }

        if (string.Equals(trimmed, "OFFLINE", StringComparison.OrdinalIgnoreCase))
        {
            return new PrimaryHostState(false, (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        }

        // Sparkplug 3.0 JSON format: {"online": true, "timestamp": 1700000000000}
        try
        {
            using var doc = JsonDocument.Parse(trimmed);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty("online", out var onlineEl) &&
                onlineEl.ValueKind is JsonValueKind.True or JsonValueKind.False)
            {
                ulong ts = 0;
                if (doc.RootElement.TryGetProperty("timestamp", out var tsEl) && tsEl.TryGetUInt64(out var parsedTs))
                {
                    ts = parsedTs;
                }

                return new PrimaryHostState(onlineEl.GetBoolean(), ts);
            }
        }
        catch (JsonException)
        {
            return null;
        }

        return null;
    }

    public static string EncodePrimaryHostStateV3(bool online, DateTimeOffset timestamp) =>
        JsonSerializer.Serialize(new { online, timestamp = timestamp.ToUnixTimeMilliseconds() });

    private static uint ResolveSparkplugDataType(TagDefinition tag) =>
        tag.Scale is not null
            ? SparkplugDataType.Double
            : SparkplugDataType.FromTagDataType(tag.DataType);

    private static uint InferDataType(object? value) =>
        value switch
        {
            bool => SparkplugDataType.Boolean,
            string => SparkplugDataType.String,
            float => SparkplugDataType.Float,
            int or short or ushort => SparkplugDataType.Int32,
            long or ulong or uint => SparkplugDataType.Int64,
            _ => SparkplugDataType.Double
        };

    private static void SetMetricValue(Payload.Types.Metric metric, uint dataType, object value)
    {
        switch (dataType)
        {
            case SparkplugDataType.Boolean:
                metric.BooleanValue = Convert.ToBoolean(value, CultureInfo.InvariantCulture);
                break;
            case SparkplugDataType.String:
                metric.StringValue = Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
                break;
            case SparkplugDataType.Float:
                metric.FloatValue = Convert.ToSingle(value, CultureInfo.InvariantCulture);
                break;
            case SparkplugDataType.Double:
                metric.DoubleValue = Convert.ToDouble(value, CultureInfo.InvariantCulture);
                break;
            case SparkplugDataType.Int16:
            case SparkplugDataType.Int32:
            case SparkplugDataType.UInt16:
                metric.IntValue = unchecked((uint)Convert.ToInt32(value, CultureInfo.InvariantCulture));
                break;
            case SparkplugDataType.UInt32:
            case SparkplugDataType.Int64:
            case SparkplugDataType.UInt64:
                metric.LongValue = unchecked((ulong)Convert.ToInt64(value, CultureInfo.InvariantCulture));
                break;
            default:
                metric.DoubleValue = Convert.ToDouble(value, CultureInfo.InvariantCulture);
                break;
        }
    }

    private static Payload.Types.PropertySet BuildPropertySet(
        SampleQuality quality,
        string? unit,
        string? g1AssetCode,
        long serverTimestampMs,
        long tagSeq,
        string isa95Path)
    {
        var props = new Payload.Types.PropertySet();

        AddStringProp(props, "Quality", quality.ToString().ToUpperInvariant());
        AddLongProp(props, "ServerTimestamp", serverTimestampMs);
        AddLongProp(props, "TagSeq", tagSeq);
        AddStringProp(props, "Isa95Path", isa95Path);

        if (!string.IsNullOrEmpty(unit))
        {
            AddStringProp(props, "Unit", unit);
        }

        if (!string.IsNullOrEmpty(g1AssetCode))
        {
            AddStringProp(props, "G1AssetCode", g1AssetCode);
        }

        return props;
    }

    private static void AddStringProp(Payload.Types.PropertySet props, string key, string value)
    {
        props.Keys.Add(key);
        props.Values.Add(new Payload.Types.PropertyValue
        {
            Type = SparkplugDataType.String,
            StringValue = value
        });
    }

    private static void AddLongProp(Payload.Types.PropertySet props, string key, long value)
    {
        props.Keys.Add(key);
        props.Values.Add(new Payload.Types.PropertyValue
        {
            Type = SparkplugDataType.Int64,
            LongValue = unchecked((ulong)value)
        });
    }
}
