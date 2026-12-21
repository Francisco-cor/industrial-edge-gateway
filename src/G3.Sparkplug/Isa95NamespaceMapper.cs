namespace G3.Sparkplug;

public sealed record Isa95SparkplugAddress(
    string Enterprise,
    string Site,
    string Area,
    string Line,
    string Cell,
    string MetricName)
{
    public string GroupId => $"{Enterprise}.{Site}.{Area}";
    public string EdgeNodeId => Line;
    public string DeviceId => Cell;
}

/// <summary>
/// Maps ISA-95 slash-delimited paths (`enterprise/site/area/line/cell/metric...`)
/// into deterministic Sparkplug B v3.0 topics (`spBv1.0/{groupId}/{messageType}/{edgeNodeId}[/{deviceId}]`)
/// per ADR-306.
/// </summary>
public static class Isa95NamespaceMapper
{
    public const string Namespace = "spBv1.0";

    public static Isa95SparkplugAddress Parse(string tagPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tagPath);
        var parts = tagPath.Trim('/').Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 6)
        {
            throw new FormatException(
                $"ISA-95 tag path '{tagPath}' must have at least 6 segments (enterprise/site/area/line/cell/metric).");
        }

        var metric = string.Join('/', parts.Skip(5));
        return new Isa95SparkplugAddress(parts[0], parts[1], parts[2], parts[3], parts[4], metric);
    }

    public static string NodeBirthTopic(string groupId, string edgeNodeId) =>
        $"{Namespace}/{groupId}/NBIRTH/{edgeNodeId}";

    public static string NodeDeathTopic(string groupId, string edgeNodeId) =>
        $"{Namespace}/{groupId}/NDEATH/{edgeNodeId}";

    public static string NodeDataTopic(string groupId, string edgeNodeId) =>
        $"{Namespace}/{groupId}/NDATA/{edgeNodeId}";

    public static string NodeCommandTopic(string groupId, string edgeNodeId) =>
        $"{Namespace}/{groupId}/NCMD/{edgeNodeId}";

    public static string DeviceBirthTopic(string groupId, string edgeNodeId, string deviceId) =>
        $"{Namespace}/{groupId}/DBIRTH/{edgeNodeId}/{deviceId}";

    public static string DeviceDeathTopic(string groupId, string edgeNodeId, string deviceId) =>
        $"{Namespace}/{groupId}/DDEATH/{edgeNodeId}/{deviceId}";

    public static string DeviceDataTopic(string groupId, string edgeNodeId, string deviceId) =>
        $"{Namespace}/{groupId}/DDATA/{edgeNodeId}/{deviceId}";

    public static string PrimaryHostStateTopic(string primaryHostId) =>
        $"{Namespace}/STATE/{primaryHostId}";
}
