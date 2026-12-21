namespace G3.Core.Models;

public sealed record ScaleConfig
{
    public double RawMin { get; init; }
    public double RawMax { get; init; }
    public double EngMin { get; init; }
    public double EngMax { get; init; }

    public double Apply(double rawValue)
    {
        var rawSpan = RawMax - RawMin;
        if (Math.Abs(rawSpan) < double.Epsilon)
        {
            throw new InvalidOperationException("Scale RawMax must differ from RawMin.");
        }

        var normalized = (rawValue - RawMin) / rawSpan;
        return EngMin + (normalized * (EngMax - EngMin));
    }
}

public sealed record TagDefinition
{
    public required string Path { get; init; }
    public required string Source { get; init; }
    public required string Address { get; init; }
    public TagDataType DataType { get; init; } = TagDataType.Float64;
    public ScaleConfig? Scale { get; init; }
    public string Unit { get; init; } = string.Empty;
    public double Deadband { get; init; }
    public int SamplingMs { get; init; } = 1000;
    public string? G1AssetCode { get; init; }
    public ModbusRegisterArea ModbusArea { get; init; } = ModbusRegisterArea.HoldingRegister;
    public bool WordSwap { get; init; }
    public SamplePriority Priority { get; init; } = SamplePriority.Normal;
}

public sealed record Sample
{
    public required string TagPath { get; init; }
    public object? Value { get; init; }
    public required SampleQuality Quality { get; init; }
    public required DateTimeOffset SourceTimestamp { get; init; }
    public required DateTimeOffset ServerTimestamp { get; init; }
    public long Seq { get; init; }
    public string? Unit { get; init; }
    public string? G1AssetCode { get; init; }
    public bool IsHistorical { get; init; }
    public SamplePriority Priority { get; init; } = SamplePriority.Normal;
}
