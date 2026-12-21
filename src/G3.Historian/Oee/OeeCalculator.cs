namespace G3.Historian.Oee;

/// <summary>
/// Deterministic OEE and Six Big Losses calculator (F3):
/// - Availability = RunTime / PlannedProductionTime
/// - Performance  = (IdealCycleTime * TotalParts) / RunTime
/// - Quality      = GoodParts / TotalParts
/// - OEE          = Availability * Performance * Quality
/// Guarantees OEE in [0, 1] and sum(state durations) == CalendarTime.
/// </summary>
public static class OeeCalculator
{
    public static OeeResult CalculateForMachine(
        MachineProfile profile,
        IReadOnlyList<MachineStateInterval> intervals,
        ProductionDelta production,
        DateTimeOffset windowStartUtc,
        DateTimeOffset windowEndUtc,
        string bucketLabel)
    {
        double runningSec = 0;
        double idleSec = 0;
        double plannedStopSec = 0;
        double unplannedStopSec = 0;
        double microstopSec = 0;

        foreach (var iv in intervals)
        {
            var start = iv.StartedAtUtc < windowStartUtc ? windowStartUtc : iv.StartedAtUtc;
            var end = iv.EndedAtUtc > windowEndUtc ? windowEndUtc : iv.EndedAtUtc;
            if (end <= start)
            {
                continue;
            }

            var dur = (end - start).TotalSeconds;
            switch (iv.State)
            {
                case OeeMachineState.Running:
                    runningSec += dur;
                    break;
                case OeeMachineState.Idle:
                    idleSec += dur;
                    break;
                case OeeMachineState.PlannedStop:
                    plannedStopSec += dur;
                    break;
                case OeeMachineState.UnplannedStop:
                    unplannedStopSec += dur;
                    break;
                case OeeMachineState.Microstop:
                    microstopSec += dur;
                    break;
            }
        }

        var calendarSec = runningSec + idleSec + plannedStopSec + unplannedStopSec + microstopSec;
        var plannedProdSec = Math.Max(0.0, calendarSec - plannedStopSec);

        var goodParts = Math.Max(0L, production.GoodParts);
        var scrapParts = Math.Max(0L, production.ScrapParts);
        var startupRejects = Math.Clamp(production.StartupRejectParts, 0L, scrapParts);
        var processDefects = scrapParts - startupRejects;
        var totalParts = goodParts + scrapParts;

        var availability = plannedProdSec > 0.0
            ? Math.Clamp(runningSec / plannedProdSec, 0.0, 1.0)
            : 0.0;

        var idealProductionTimeSec = profile.IdealCycleTimeSeconds * totalParts;
        var performance = runningSec > 0.0
            ? Math.Clamp(idealProductionTimeSec / runningSec, 0.0, 1.0)
            : 0.0;

        var quality = totalParts > 0
            ? Math.Clamp((double)goodParts / totalParts, 0.0, 1.0)
            : 0.0;

        var oee = Math.Clamp(availability * performance * quality, 0.0, 1.0);

        var reducedSpeedSec = Math.Max(0.0, runningSec - idealProductionTimeSec);
        var losses = new SixBigLosses(
            EquipmentFailureSeconds: Math.Round(unplannedStopSec, 3),
            SetupAndAdjustmentsSeconds: Math.Round(idleSec, 3),
            IdlingAndMinorStopsSeconds: Math.Round(microstopSec, 3),
            ReducedSpeedSeconds: Math.Round(reducedSpeedSec, 3),
            ProcessDefectsSeconds: Math.Round(processDefects * profile.IdealCycleTimeSeconds, 3),
            StartupRejectsSeconds: Math.Round(startupRejects * profile.IdealCycleTimeSeconds, 3));

        return new OeeResult(
            ScopeId: profile.MachineId,
            BucketLabel: bucketLabel,
            WindowStartUtc: windowStartUtc,
            WindowEndUtc: windowEndUtc,
            CalendarTimeSeconds: Math.Round(calendarSec, 3),
            PlannedProductionTimeSeconds: Math.Round(plannedProdSec, 3),
            RunningTimeSeconds: Math.Round(runningSec, 3),
            IdleTimeSeconds: Math.Round(idleSec, 3),
            PlannedStopTimeSeconds: Math.Round(plannedStopSec, 3),
            UnplannedStopTimeSeconds: Math.Round(unplannedStopSec, 3),
            MicrostopTimeSeconds: Math.Round(microstopSec, 3),
            GoodParts: goodParts,
            ScrapParts: scrapParts,
            Availability: Math.Round(availability, 6),
            Performance: Math.Round(performance, 6),
            Quality: Math.Round(quality, 6),
            Oee: Math.Round(oee, 6),
            Losses: losses);
    }

    /// <summary>
    /// Aggregates multiple machines on the same line using proper time-weighted and ideal-cycle-weighted
    /// sums (never naive arithmetic averaging of machine percentages).
    /// </summary>
    public static OeeResult AggregateLine(
        string lineId,
        IReadOnlyList<(MachineProfile Profile, OeeResult Result)> machineResults,
        DateTimeOffset windowStartUtc,
        DateTimeOffset windowEndUtc,
        string bucketLabel)
    {
        if (machineResults.Count == 0)
        {
            var cal = Math.Max(0.0, (windowEndUtc - windowStartUtc).TotalSeconds);
            return new OeeResult(
                lineId, bucketLabel, windowStartUtc, windowEndUtc,
                cal, 0, 0, 0, cal, 0, 0, 0, 0, 0, 0, 0, 0,
                new SixBigLosses(0, 0, 0, 0, 0, 0));
        }

        var calTotal = machineResults.Sum(x => x.Result.CalendarTimeSeconds);
        var plannedProdTotal = machineResults.Sum(x => x.Result.PlannedProductionTimeSeconds);
        var runningTotal = machineResults.Sum(x => x.Result.RunningTimeSeconds);
        var idleTotal = machineResults.Sum(x => x.Result.IdleTimeSeconds);
        var plannedStopTotal = machineResults.Sum(x => x.Result.PlannedStopTimeSeconds);
        var unplannedStopTotal = machineResults.Sum(x => x.Result.UnplannedStopTimeSeconds);
        var microstopTotal = machineResults.Sum(x => x.Result.MicrostopTimeSeconds);
        var goodTotal = machineResults.Sum(x => x.Result.GoodParts);
        var scrapTotal = machineResults.Sum(x => x.Result.ScrapParts);

        var idealTotalTime = machineResults.Sum(x => x.Profile.IdealCycleTimeSeconds * (x.Result.GoodParts + x.Result.ScrapParts));
        var idealGoodTime = machineResults.Sum(x => x.Profile.IdealCycleTimeSeconds * x.Result.GoodParts);

        var availability = plannedProdTotal > 0.0 ? Math.Clamp(runningTotal / plannedProdTotal, 0.0, 1.0) : 0.0;
        var performance = runningTotal > 0.0 ? Math.Clamp(idealTotalTime / runningTotal, 0.0, 1.0) : 0.0;
        var quality = idealTotalTime > 0.0 ? Math.Clamp(idealGoodTime / idealTotalTime, 0.0, 1.0) : 0.0;
        var oee = Math.Clamp(availability * performance * quality, 0.0, 1.0);

        var losses = new SixBigLosses(
            EquipmentFailureSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.EquipmentFailureSeconds), 3),
            SetupAndAdjustmentsSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.SetupAndAdjustmentsSeconds), 3),
            IdlingAndMinorStopsSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.IdlingAndMinorStopsSeconds), 3),
            ReducedSpeedSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.ReducedSpeedSeconds), 3),
            ProcessDefectsSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.ProcessDefectsSeconds), 3),
            StartupRejectsSeconds: Math.Round(machineResults.Sum(x => x.Result.Losses.StartupRejectsSeconds), 3));

        return new OeeResult(
            lineId,
            bucketLabel,
            windowStartUtc,
            windowEndUtc,
            Math.Round(calTotal, 3),
            Math.Round(plannedProdTotal, 3),
            Math.Round(runningTotal, 3),
            Math.Round(idleTotal, 3),
            Math.Round(plannedStopTotal, 3),
            Math.Round(unplannedStopTotal, 3),
            Math.Round(microstopTotal, 3),
            goodTotal,
            scrapTotal,
            Math.Round(availability, 6),
            Math.Round(performance, 6),
            Math.Round(quality, 6),
            Math.Round(oee, 6),
            losses);
    }
}
