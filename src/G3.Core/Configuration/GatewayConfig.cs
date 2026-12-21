using G3.Core.Models;

namespace G3.Core.Configuration;

public sealed record GatewayConfig
{
    public string GatewayId { get; init; } = "gw-laguna-01";
    public int ChannelCapacity { get; init; } = 10_000;
    public MqttConfig Mqtt { get; init; } = new();
    public List<SourceConfig> Sources { get; init; } = [];
    public List<TagDefinition> Tags { get; init; } = [];
}

public sealed record MqttConfig
{
    public string Host { get; init; } = "127.0.0.1";
    public int Port { get; init; } = 1883;
    public string ClientId { get; init; } = "g3-edge-gateway";
    public string TopicPrefix { get; init; } = "g3/v1/raw";
    public int QualityOfService { get; init; } = 1;
    public int ReconnectDelayMs { get; init; } = 2000;
}

public sealed record SourceConfig
{
    public required string Name { get; init; }
    public required string Type { get; init; } // "opcua" | "modbus"

    // OPC UA properties
    public string? Endpoint { get; init; }
    public string SecurityPolicy { get; init; } = "None";

    // Modbus TCP properties
    public string? Host { get; init; }
    public int Port { get; init; } = 502;
    public byte UnitId { get; init; } = 1;
    public int MaxBatchRegisters { get; init; } = 120;
    public int MaxBatchGap { get; init; } = 8;

    // Shared driver parameters
    public int DefaultSamplingMs { get; init; } = 1000;
    public int ReconnectDelayMs { get; init; } = 2000;
    public int TimeoutMs { get; init; } = 5000;
}
