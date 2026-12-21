namespace G3.Historian.Oee;

public sealed record ShiftDefinition(string Name, TimeOnly StartTimeUtc, TimeOnly EndTimeUtc);

public sealed record PlannedStopWindow(string LineId, DateTimeOffset StartUtc, DateTimeOffset EndUtc, string Reason);

public sealed record TimeBucketWindow(string Label, DateTimeOffset StartUtc, DateTimeOffset EndUtc);

/// <summary>
/// Shift schedule and planned-stop calendar per production line (F3).
/// Defaults to standard 3x8h plant shifts: T1 (06:00-14:00), T2 (14:00-22:00), T3 (22:00-06:00 UTC).
/// </summary>
public sealed class ShiftCalendar
{
    private readonly List<ShiftDefinition> _shifts;
    private readonly List<PlannedStopWindow> _plannedStops;

    public IReadOnlyList<ShiftDefinition> Shifts => _shifts;
    public IReadOnlyList<PlannedStopWindow> PlannedStops => _plannedStops;

    public ShiftCalendar(
        IEnumerable<ShiftDefinition>? shifts = null,
        IEnumerable<PlannedStopWindow>? plannedStops = null)
    {
        _shifts = shifts?.ToList() ??
        [
            new ShiftDefinition("T1-Morning", new TimeOnly(6, 0), new TimeOnly(14, 0)),
            new ShiftDefinition("T2-Afternoon", new TimeOnly(14, 0), new TimeOnly(22, 0)),
            new ShiftDefinition("T3-Night", new TimeOnly(22, 0), new TimeOnly(6, 0))
        ];
        _plannedStops = plannedStops?.ToList() ?? [];
    }

    public IReadOnlyList<PlannedStopWindow> GetPlannedStops(string lineId, DateTimeOffset fromUtc, DateTimeOffset toUtc) =>
        _plannedStops
            .Where(p => string.Equals(p.LineId, lineId, StringComparison.OrdinalIgnoreCase) &&
                        p.EndUtc > fromUtc && p.StartUtc < toUtc)
            .Select(p => p with
            {
                StartUtc = p.StartUtc < fromUtc ? fromUtc : p.StartUtc,
                EndUtc = p.EndUtc > toUtc ? toUtc : p.EndUtc
            })
            .OrderBy(p => p.StartUtc)
            .ToList();

    public IReadOnlyList<TimeBucketWindow> GenerateBuckets(DateTimeOffset fromUtc, DateTimeOffset toUtc, OeeGranularity granularity)
    {
        if (toUtc <= fromUtc)
        {
            return [];
        }

        return granularity == OeeGranularity.Hour
            ? GenerateHourBuckets(fromUtc, toUtc)
            : GenerateShiftBuckets(fromUtc, toUtc);
    }

    private static List<TimeBucketWindow> GenerateHourBuckets(DateTimeOffset fromUtc, DateTimeOffset toUtc)
    {
        var buckets = new List<TimeBucketWindow>();
        var cursor = new DateTimeOffset(fromUtc.Year, fromUtc.Month, fromUtc.Day, fromUtc.Hour, 0, 0, TimeSpan.Zero);

        while (cursor < toUtc)
        {
            var next = cursor.AddHours(1);
            var start = cursor < fromUtc ? fromUtc : cursor;
            var end = next > toUtc ? toUtc : next;
            if (end > start)
            {
                buckets.Add(new TimeBucketWindow(cursor.ToString("yyyy-MM-ddTHH:00Z", System.Globalization.CultureInfo.InvariantCulture), start, end));
            }

            cursor = next;
        }

        return buckets;
    }

    private List<TimeBucketWindow> GenerateShiftBuckets(DateTimeOffset fromUtc, DateTimeOffset toUtc)
    {
        var buckets = new List<TimeBucketWindow>();
        var dayStart = new DateTimeOffset(fromUtc.Year, fromUtc.Month, fromUtc.Day, 0, 0, 0, TimeSpan.Zero).AddDays(-1);
        var dayLimit = new DateTimeOffset(toUtc.Year, toUtc.Month, toUtc.Day, 0, 0, 0, TimeSpan.Zero).AddDays(1);

        for (var day = dayStart; day <= dayLimit; day = day.AddDays(1))
        {
            foreach (var shift in _shifts)
            {
                var start = day.Add(shift.StartTimeUtc.ToTimeSpan());
                var end = shift.EndTimeUtc > shift.StartTimeUtc
                    ? day.Add(shift.EndTimeUtc.ToTimeSpan())
                    : day.AddDays(1).Add(shift.EndTimeUtc.ToTimeSpan());

                if (end <= fromUtc || start >= toUtc)
                {
                    continue;
                }

                var clippedStart = start < fromUtc ? fromUtc : start;
                var clippedEnd = end > toUtc ? toUtc : end;
                if (clippedEnd > clippedStart)
                {
                    var label = $"{day:yyyy-MM-dd} {shift.Name}";
                    buckets.Add(new TimeBucketWindow(label, clippedStart, clippedEnd));
                }
            }
        }

        return buckets.OrderBy(b => b.StartUtc).ToList();
    }
}
