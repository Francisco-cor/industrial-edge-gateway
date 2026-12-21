using G3.Historian.Oee;
using G3.Historian.Storage;

namespace G3.PlantData.Services;

public sealed record LineOeeResponse(
    string Line,
    DateTimeOffset FromUtc,
    DateTimeOffset ToUtc,
    OeeGranularity Granularity,
    OeeResult Summary,
    IReadOnlyList<OeeResult> Buckets);

public sealed record MachineStatesResponse(
    string MachineId,
    string LineId,
    DateTimeOffset FromUtc,
    DateTimeOffset ToUtc,
    double MicrostopThresholdSeconds,
    IReadOnlyList<MachineStateInterval> States);

public sealed record LineLossesResponse(
    string Line,
    DateTimeOffset FromUtc,
    DateTimeOffset ToUtc,
    SixBigLosses TotalLosses,
    IReadOnlyList<MachineLossesItem> ByMachine);

public sealed record MachineLossesItem(string MachineId, SixBigLosses Losses);

public sealed class OeeQueryService
{
    private readonly IHistorianRepository _historian;
    private readonly PlantTopologyRegistry _topology;

    public OeeQueryService(IHistorianRepository historian, PlantTopologyRegistry topology)
    {
        _historian = historian;
        _topology = topology;
    }

    public async Task<LineOeeResponse?> GetLineOeeAsync(
        string lineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        OeeGranularity granularity,
        CancellationToken ct)
    {
        var machines = _topology.GetMachinesForLine(lineId);
        if (machines.Count == 0)
        {
            return null;
        }

        var buckets = _topology.Calendar.GenerateBuckets(fromUtc, toUtc, granularity);
        var plannedStops = _topology.Calendar.GetPlannedStops(lineId, fromUtc, toUtc);

        // Pre-fetch state events for every machine in the line over [fromUtc, toUtc]
        var intervalsByMachine = new Dictionary<string, IReadOnlyList<MachineStateInterval>>(StringComparer.OrdinalIgnoreCase);
        foreach (var m in machines)
        {
            var events = await _historian.QueryStateEventsAsync(m.Profile.MachineId, fromUtc, toUtc, ct);
            intervalsByMachine[m.Profile.MachineId] = MachineStateResolver.ResolveIntervals(
                m.Profile.MachineId,
                m.Profile.LineId,
                events,
                fromUtc,
                toUtc,
                m.Profile.MicrostopThresholdSeconds,
                plannedStops);
        }

        var bucketResults = new List<OeeResult>(buckets.Count);
        foreach (var b in buckets)
        {
            var machineBucketResults = new List<(MachineProfile Profile, OeeResult Result)>(machines.Count);
            foreach (var m in machines)
            {
                var prod = await _historian.QueryProductionDeltaAsync(
                    m.Profile.MachineId,
                    m.GoodPartsTagPath,
                    m.ScrapPartsTagPath,
                    b.StartUtc,
                    b.EndUtc,
                    ct);
                var result = OeeCalculator.CalculateForMachine(
                    m.Profile,
                    intervalsByMachine[m.Profile.MachineId],
                    prod,
                    b.StartUtc,
                    b.EndUtc,
                    b.Label);
                machineBucketResults.Add((m.Profile, result));
            }

            bucketResults.Add(OeeCalculator.AggregateLine(lineId, machineBucketResults, b.StartUtc, b.EndUtc, b.Label));
        }

        // Overall line summary over [fromUtc, toUtc]
        var fullMachineResults = new List<(MachineProfile Profile, OeeResult Result)>(machines.Count);
        foreach (var m in machines)
        {
            var prod = await _historian.QueryProductionDeltaAsync(
                m.Profile.MachineId,
                m.GoodPartsTagPath,
                m.ScrapPartsTagPath,
                fromUtc,
                toUtc,
                ct);
            var res = OeeCalculator.CalculateForMachine(
                m.Profile,
                intervalsByMachine[m.Profile.MachineId],
                prod,
                fromUtc,
                toUtc,
                "Summary");
            fullMachineResults.Add((m.Profile, res));
        }

        var summary = OeeCalculator.AggregateLine(lineId, fullMachineResults, fromUtc, toUtc, "Summary");
        return new LineOeeResponse(lineId, fromUtc, toUtc, granularity, summary, bucketResults);
    }

    public async Task<MachineStatesResponse?> GetMachineStatesAsync(
        string machineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken ct)
    {
        var machine = _topology.GetMachine(machineId);
        if (machine is null)
        {
            return null;
        }

        var events = await _historian.QueryStateEventsAsync(machine.Profile.MachineId, fromUtc, toUtc, ct);
        var plannedStops = _topology.Calendar.GetPlannedStops(machine.Profile.LineId, fromUtc, toUtc);
        var intervals = MachineStateResolver.ResolveIntervals(
            machine.Profile.MachineId,
            machine.Profile.LineId,
            events,
            fromUtc,
            toUtc,
            machine.Profile.MicrostopThresholdSeconds,
            plannedStops);

        return new MachineStatesResponse(
            machine.Profile.MachineId,
            machine.Profile.LineId,
            fromUtc,
            toUtc,
            machine.Profile.MicrostopThresholdSeconds,
            intervals);
    }

    public async Task<LineLossesResponse?> GetLineLossesAsync(
        string lineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken ct)
    {
        var machines = _topology.GetMachinesForLine(lineId);
        if (machines.Count == 0)
        {
            return null;
        }

        var plannedStops = _topology.Calendar.GetPlannedStops(lineId, fromUtc, toUtc);
        var machineResults = new List<(MachineProfile Profile, OeeResult Result)>(machines.Count);
        var byMachine = new List<MachineLossesItem>(machines.Count);

        foreach (var m in machines)
        {
            var events = await _historian.QueryStateEventsAsync(m.Profile.MachineId, fromUtc, toUtc, ct);
            var intervals = MachineStateResolver.ResolveIntervals(
                m.Profile.MachineId,
                m.Profile.LineId,
                events,
                fromUtc,
                toUtc,
                m.Profile.MicrostopThresholdSeconds,
                plannedStops);
            var prod = await _historian.QueryProductionDeltaAsync(
                m.Profile.MachineId,
                m.GoodPartsTagPath,
                m.ScrapPartsTagPath,
                fromUtc,
                toUtc,
                ct);
            var oee = OeeCalculator.CalculateForMachine(m.Profile, intervals, prod, fromUtc, toUtc, "Losses");
            machineResults.Add((m.Profile, oee));
            byMachine.Add(new MachineLossesItem(m.Profile.MachineId, oee.Losses));
        }

        var summary = OeeCalculator.AggregateLine(lineId, machineResults, fromUtc, toUtc, "Losses");
        return new LineLossesResponse(lineId, fromUtc, toUtc, summary.Losses, byMachine);
    }
}
