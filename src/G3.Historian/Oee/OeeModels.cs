using System.Text.Json.Serialization;

namespace G3.Historian.Oee;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum OeeMachineState
{
    Running = 0,
    Idle = 1,
    PlannedStop = 2,
    UnplannedStop = 3,
    Microstop = 4
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum OeeGranularity
{
    Shift,
    Hour
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum AggregateFunction
{
    Avg,
    Min,
    Max,
    Last
}

public sealed record MachineStateEvent(
    string MachineId,
    string LineId,
    OeeMachineState RawState,
    DateTimeOffset TimestampUtc,
    string? Reason = null);

public sealed record MachineStateInterval(
    string MachineId,
    string LineId,
    OeeMachineState State,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset EndedAtUtc,
    string? Reason = null)
{
    public double DurationSeconds => Math.Max(0.0, (EndedAtUtc - StartedAtUtc).TotalSeconds);
}

public sealed record ProductionDelta(
    string MachineId,
    DateTimeOffset WindowStartUtc,
    DateTimeOffset WindowEndUtc,
    long GoodParts,
    long ScrapParts,
    long StartupRejectParts = 0);

public sealed record MachineProfile(
    string MachineId,
    string LineId,
    double IdealCycleTimeSeconds,
    double MicrostopThresholdSeconds = 120.0);

public sealed record SixBigLosses(
    double EquipmentFailureSeconds,
    double SetupAndAdjustmentsSeconds,
    double IdlingAndMinorStopsSeconds,
    double ReducedSpeedSeconds,
    double ProcessDefectsSeconds,
    double StartupRejectsSeconds)
{
    public double TotalLossSeconds =>
        EquipmentFailureSeconds +
        SetupAndAdjustmentsSeconds +
        IdlingAndMinorStopsSeconds +
        ReducedSpeedSeconds +
        ProcessDefectsSeconds +
        StartupRejectsSeconds;
}

public sealed record OeeResult(
    string ScopeId,
    string BucketLabel,
    DateTimeOffset WindowStartUtc,
    DateTimeOffset WindowEndUtc,
    double CalendarTimeSeconds,
    double PlannedProductionTimeSeconds,
    double RunningTimeSeconds,
    double IdleTimeSeconds,
    double PlannedStopTimeSeconds,
    double UnplannedStopTimeSeconds,
    double MicrostopTimeSeconds,
    long GoodParts,
    long ScrapParts,
    double Availability,
    double Performance,
    double Quality,
    double Oee,
    SixBigLosses Losses);

public readonly record struct AggregatedSampleBucket(
    DateTimeOffset BucketUtc,
    double Value,
    double Min,
    double Max,
    double Avg,
    double Last,
    long SampleCount);
