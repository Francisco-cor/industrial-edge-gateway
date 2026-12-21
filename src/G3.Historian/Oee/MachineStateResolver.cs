namespace G3.Historian.Oee;

/// <summary>
/// Converts raw ordered (or late-arriving) machine state events into contiguous, non-overlapping
/// <see cref="MachineStateInterval"/> records over [fromUtc, toUtc], automatically:
/// - classifying short unplanned stops (&lt; MicrostopThresholdSeconds) as MICROSTOP,
/// - overlaying scheduled PlannedStop windows from the line ShiftCalendar, and
/// - guaranteeing sum(interval.DurationSeconds) == (toUtc - fromUtc).TotalSeconds.
/// </summary>
public static class MachineStateResolver
{
    public static IReadOnlyList<MachineStateInterval> ResolveIntervals(
        string machineId,
        string lineId,
        IEnumerable<MachineStateEvent> events,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        double microstopThresholdSeconds = 120.0,
        IEnumerable<PlannedStopWindow>? plannedStops = null,
        OeeMachineState defaultInitialState = OeeMachineState.Idle)
    {
        if (toUtc <= fromUtc)
        {
            return [];
        }

        var ordered = events
            .Where(e => string.Equals(e.MachineId, machineId, StringComparison.OrdinalIgnoreCase))
            .OrderBy(e => e.TimestampUtc)
            .ToList();

        // Determine active state at fromUtc from the latest event <= fromUtc
        var currentState = defaultInitialState;
        string? currentReason = null;
        var startIdx = 0;

        while (startIdx < ordered.Count && ordered[startIdx].TimestampUtc <= fromUtc)
        {
            currentState = ordered[startIdx].RawState;
            currentReason = ordered[startIdx].Reason;
            startIdx++;
        }

        var rawIntervals = new List<MachineStateInterval>();
        var cursor = fromUtc;

        for (var i = startIdx; i < ordered.Count; i++)
        {
            var ev = ordered[i];
            if (ev.TimestampUtc >= toUtc)
            {
                break;
            }

            if (ev.TimestampUtc > cursor)
            {
                rawIntervals.Add(new MachineStateInterval(machineId, lineId, currentState, cursor, ev.TimestampUtc, currentReason));
                cursor = ev.TimestampUtc;
            }

            currentState = ev.RawState;
            currentReason = ev.Reason;
        }

        if (cursor < toUtc)
        {
            rawIntervals.Add(new MachineStateInterval(machineId, lineId, currentState, cursor, toUtc, currentReason));
        }

        // Merge consecutive identical states before microstop classification
        var merged = MergeAdjacent(rawIntervals);

        // Classify unplanned stops shorter than threshold as MICROSTOP
        var classified = merged.Select(interval =>
        {
            if (interval.State == OeeMachineState.UnplannedStop &&
                interval.DurationSeconds < microstopThresholdSeconds)
            {
                return interval with
                {
                    State = OeeMachineState.Microstop,
                    Reason = string.IsNullOrEmpty(interval.Reason) ? "Microstop (< threshold)" : interval.Reason
                };
            }

            return interval;
        }).ToList();

        // Overlay scheduled planned stops from calendar
        var stops = plannedStops?.Where(p => p.EndUtc > fromUtc && p.StartUtc < toUtc).OrderBy(p => p.StartUtc).ToList();
        if (stops is { Count: > 0 })
        {
            classified = OverlayPlannedStops(classified, stops);
        }

        return MergeAdjacent(classified);
    }

    public static OeeMachineState ParseStateTagValue(object? value)
    {
        if (value is null)
        {
            return OeeMachineState.Idle;
        }

        if (value is string s)
        {
            return s.Trim().ToUpperInvariant() switch
            {
                "RUNNING" or "0" => OeeMachineState.Running,
                "IDLE" or "1" => OeeMachineState.Idle,
                "PLANNED_STOP" or "PLANNEDSTOP" or "2" => OeeMachineState.PlannedStop,
                "UNPLANNED_STOP" or "UNPLANNEDSTOP" or "3" => OeeMachineState.UnplannedStop,
                "MICROSTOP" or "4" => OeeMachineState.Microstop,
                _ => OeeMachineState.Idle
            };
        }

        try
        {
            var code = Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture);
            return code switch
            {
                0 => OeeMachineState.Running,
                1 => OeeMachineState.Idle,
                2 => OeeMachineState.PlannedStop,
                3 => OeeMachineState.UnplannedStop,
                4 => OeeMachineState.Microstop,
                _ => OeeMachineState.Idle
            };
        }
        catch
        {
            return OeeMachineState.Idle;
        }
    }

    private static List<MachineStateInterval> OverlayPlannedStops(
        List<MachineStateInterval> intervals,
        List<PlannedStopWindow> stops)
    {
        var current = intervals;
        foreach (var stop in stops)
        {
            var next = new List<MachineStateInterval>(current.Count + 2);
            foreach (var iv in current)
            {
                if (iv.EndedAtUtc <= stop.StartUtc || iv.StartedAtUtc >= stop.EndUtc)
                {
                    next.Add(iv);
                    continue;
                }

                if (iv.StartedAtUtc < stop.StartUtc)
                {
                    next.Add(iv with { EndedAtUtc = stop.StartUtc });
                }

                var ovStart = iv.StartedAtUtc > stop.StartUtc ? iv.StartedAtUtc : stop.StartUtc;
                var ovEnd = iv.EndedAtUtc < stop.EndUtc ? iv.EndedAtUtc : stop.EndUtc;
                if (ovEnd > ovStart)
                {
                    next.Add(new MachineStateInterval(iv.MachineId, iv.LineId, OeeMachineState.PlannedStop, ovStart, ovEnd, stop.Reason));
                }

                if (iv.EndedAtUtc > stop.EndUtc)
                {
                    next.Add(iv with { StartedAtUtc = stop.EndUtc });
                }
            }

            current = next;
        }

        return current;
    }

    private static List<MachineStateInterval> MergeAdjacent(List<MachineStateInterval> intervals)
    {
        if (intervals.Count <= 1)
        {
            return intervals;
        }

        var result = new List<MachineStateInterval>(intervals.Count) { intervals[0] };
        for (var i = 1; i < intervals.Count; i++)
        {
            var prev = result[^1];
            var cur = intervals[i];
            if (prev.State == cur.State && prev.EndedAtUtc == cur.StartedAtUtc)
            {
                result[^1] = prev with { EndedAtUtc = cur.EndedAtUtc };
            }
            else
            {
                result.Add(cur);
            }
        }

        return result;
    }
}
