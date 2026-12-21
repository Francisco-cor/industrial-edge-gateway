using G3.Historian.Oee;
using Xunit;

namespace G3.Tests;

public sealed class OeeGoldenAndPropertyTests
{
    private static readonly DateTimeOffset ShiftStart = new(2026, 12, 21, 6, 0, 0, TimeSpan.Zero);

    [Fact]
    public void GoldenScenario1WorldClassShiftMatchesWithinHalfPoint()
    {
        // 8h shift (28,800s): 30m planned stop (1,800s) -> 27,000s planned prod
        // 15m unplanned breakdown (900s) -> 26,100s running
        // Ideal cycle = 6s, 4,100 good + 50 scrap = 4,150 total parts
        // Expected: A = 26100/27000 = 0.966667, P = (6*4150)/26100 = 0.954023, Q = 4100/4150 = 0.987952, OEE = 0.911111
        var shiftEnd = ShiftStart.AddHours(8);
        var profile = new MachineProfile("iny01", "linea1", IdealCycleTimeSeconds: 6.0, MicrostopThresholdSeconds: 120.0);
        var plannedStops = new[] { new PlannedStopWindow("linea1", ShiftStart.AddHours(4), ShiftStart.AddHours(4.5), "Scheduled meal break") };

        var events = new[]
        {
            new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, ShiftStart),
            new MachineStateEvent("iny01", "linea1", OeeMachineState.UnplannedStop, ShiftStart.AddHours(2), "Jam"),
            new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, ShiftStart.AddHours(2).AddMinutes(15))
        };

        var intervals = MachineStateResolver.ResolveIntervals("iny01", "linea1", events, ShiftStart, shiftEnd, 120.0, plannedStops);
        var result = OeeCalculator.CalculateForMachine(profile, intervals, new ProductionDelta("iny01", ShiftStart, shiftEnd, 4100, 50), ShiftStart, shiftEnd, "T1");

        Assert.InRange(Math.Abs((result.Availability * 100.0) - 96.67), 0, 0.5);
        Assert.InRange(Math.Abs((result.Performance * 100.0) - 95.40), 0, 0.5);
        Assert.InRange(Math.Abs((result.Quality * 100.0) - 98.80), 0, 0.5);
        Assert.InRange(Math.Abs((result.Oee * 100.0) - 91.11), 0, 0.5);
        Assert.Equal(28_800.0, result.CalendarTimeSeconds, precision: 2);
    }

    [Fact]
    public void GoldenScenario2MicrostopsClassifiedSeparatelyFromEquipmentFailures()
    {
        // 8h shift (28,800s), no planned stops:
        // 10 short stops of 45s each (< 120s threshold -> 450s MICROSTOP)
        // 1 breakdown of 900s (>= 120s threshold -> 900s UNPLANNED_STOP)
        // Running = 28800 - 1350 = 27,450s; Ideal cycle 6s; 4,400 good + 100 scrap = 4,500 total
        // Golden: A = 27450/28800 = 95.31%, P = 27000/27450 = 98.36%, Q = 4400/4500 = 97.78%, OEE = 91.67%
        var shiftEnd = ShiftStart.AddHours(8);
        var profile = new MachineProfile("iny01", "linea1", IdealCycleTimeSeconds: 6.0, MicrostopThresholdSeconds: 120.0);

        var events = new List<MachineStateEvent>
        {
            new("iny01", "linea1", OeeMachineState.Running, ShiftStart)
        };
        for (var i = 0; i < 10; i++)
        {
            var start = ShiftStart.AddMinutes(20 + (i * 25));
            events.Add(new MachineStateEvent("iny01", "linea1", OeeMachineState.UnplannedStop, start, "Sensor trip"));
            events.Add(new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, start.AddSeconds(45)));
        }

        events.Add(new MachineStateEvent("iny01", "linea1", OeeMachineState.UnplannedStop, ShiftStart.AddHours(6), "Motor overload"));
        events.Add(new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, ShiftStart.AddHours(6).AddMinutes(15)));

        var intervals = MachineStateResolver.ResolveIntervals("iny01", "linea1", events, ShiftStart, shiftEnd, 120.0);
        var result = OeeCalculator.CalculateForMachine(profile, intervals, new ProductionDelta("iny01", ShiftStart, shiftEnd, 4400, 100), ShiftStart, shiftEnd, "T1");

        Assert.Equal(450.0, result.MicrostopTimeSeconds, precision: 2);
        Assert.Equal(900.0, result.UnplannedStopTimeSeconds, precision: 2);
        Assert.Equal(450.0, result.Losses.IdlingAndMinorStopsSeconds, precision: 2);
        Assert.Equal(900.0, result.Losses.EquipmentFailureSeconds, precision: 2);
        Assert.InRange(Math.Abs((result.Oee * 100.0) - 91.67), 0, 0.5);
    }

    [Fact]
    public void GoldenScenario3ReducedSpeedAndQualityDefectsIncludingStartupRejects()
    {
        // 4h window (14,400s), 100% running, ideal cycle 8s, actual cycle 10s -> 1,440 total parts
        // 1,296 good, 144 scrap (44 startup rejects + 100 process defects)
        // Golden: A = 100%, P = (8*1440)/14400 = 80%, Q = 1296/1440 = 90%, OEE = 72.0%
        var end = ShiftStart.AddHours(4);
        var profile = new MachineProfile("iny02", "linea1", IdealCycleTimeSeconds: 8.0);
        var intervals = MachineStateResolver.ResolveIntervals(
            "iny02", "linea1",
            [new MachineStateEvent("iny02", "linea1", OeeMachineState.Running, ShiftStart)],
            ShiftStart, end);

        var result = OeeCalculator.CalculateForMachine(
            profile, intervals,
            new ProductionDelta("iny02", ShiftStart, end, GoodParts: 1296, ScrapParts: 144, StartupRejectParts: 44),
            ShiftStart, end, "H1-H4");

        Assert.InRange(Math.Abs((result.Availability * 100.0) - 100.0), 0, 0.5);
        Assert.InRange(Math.Abs((result.Performance * 100.0) - 80.0), 0, 0.5);
        Assert.InRange(Math.Abs((result.Quality * 100.0) - 90.0), 0, 0.5);
        Assert.InRange(Math.Abs((result.Oee * 100.0) - 72.0), 0, 0.5);
        Assert.Equal(2880.0, result.Losses.ReducedSpeedSeconds, precision: 2);
        Assert.Equal(800.0, result.Losses.ProcessDefectsSeconds, precision: 2);
        Assert.Equal(352.0, result.Losses.StartupRejectsSeconds, precision: 2);
    }

    [Fact]
    public void GoldenScenario4FullyScheduledPlannedMaintenanceWindowHasZeroOeeAndExactCalendarTime()
    {
        var end = ShiftStart.AddHours(4);
        var profile = new MachineProfile("iny03", "linea1", IdealCycleTimeSeconds: 5.0);
        var planned = new[] { new PlannedStopWindow("linea1", ShiftStart, end, "Preventive PM") };
        var intervals = MachineStateResolver.ResolveIntervals("iny03", "linea1", [], ShiftStart, end, 120.0, planned);

        var result = OeeCalculator.CalculateForMachine(profile, intervals, new ProductionDelta("iny03", ShiftStart, end, 0, 0), ShiftStart, end, "PM");

        Assert.Equal(14_400.0, result.CalendarTimeSeconds, precision: 2);
        Assert.Equal(14_400.0, result.PlannedStopTimeSeconds, precision: 2);
        Assert.Equal(0.0, result.PlannedProductionTimeSeconds, precision: 2);
        Assert.Equal(0.0, result.Oee, precision: 4);
    }

    [Fact]
    public void GoldenScenario5WeightedMultiMachineLineAggregationMatchesAnalyticalGolden()
    {
        // 1h window (3,600s) across 3 machines:
        // iny01 (ideal 6s): running 3,000s, idle 600s, 450 good + 0 scrap -> idealGood = 2700s
        // iny02 (ideal 8s): running 3,600s, 360 good + 40 scrap (400 tot) -> idealTotal = 3200s, idealGood = 2880s
        // iny03 (ideal 5s): running 1,800s, plannedStop 1,800s, 360 good + 0 scrap -> idealGood = 1800s
        // Line totals: PlannedProd = 3600+3600+1800 = 9000s; Running = 8400s; idealTotal = 2700+3200+1800 = 7700s; idealGood = 7380s
        // Golden Line OEE = 7380 / 9000 = 82.00%
        var end = ShiftStart.AddHours(1);
        var p1 = new MachineProfile("iny01", "linea1", 6.0);
        var p2 = new MachineProfile("iny02", "linea1", 8.0);
        var p3 = new MachineProfile("iny03", "linea1", 5.0);

        var r1 = OeeCalculator.CalculateForMachine(p1,
            [new("iny01", "linea1", OeeMachineState.Running, ShiftStart, ShiftStart.AddSeconds(3000)),
             new("iny01", "linea1", OeeMachineState.Idle, ShiftStart.AddSeconds(3000), end)],
            new("iny01", ShiftStart, end, 450, 0), ShiftStart, end, "1h");

        var r2 = OeeCalculator.CalculateForMachine(p2,
            [new("iny02", "linea1", OeeMachineState.Running, ShiftStart, end)],
            new("iny02", ShiftStart, end, 360, 40), ShiftStart, end, "1h");

        var r3 = OeeCalculator.CalculateForMachine(p3,
            [new("iny03", "linea1", OeeMachineState.Running, ShiftStart, ShiftStart.AddSeconds(1800)),
             new("iny03", "linea1", OeeMachineState.PlannedStop, ShiftStart.AddSeconds(1800), end)],
            new("iny03", ShiftStart, end, 360, 0), ShiftStart, end, "1h");

        var line = OeeCalculator.AggregateLine("linea1", [(p1, r1), (p2, r2), (p3, r3)], ShiftStart, end, "1h");

        Assert.InRange(Math.Abs((line.Oee * 100.0) - 82.00), 0, 0.5);
        Assert.Equal(10_800.0, line.CalendarTimeSeconds, precision: 2);
        Assert.Equal(9_000.0, line.PlannedProductionTimeSeconds, precision: 2);
    }

    [Fact]
    public void PropertyTestOeeAlwaysInUnitIntervalAndStateSumEqualsCalendarTimeAcross200RandomScenarios()
    {
        var rng = new Random(20261221);
        var states = Enum.GetValues<OeeMachineState>();

        for (var trial = 0; trial < 200; trial++)
        {
            var durationMinutes = rng.Next(15, 720);
            var from = ShiftStart.AddMinutes(rng.Next(0, 1440));
            var to = from.AddMinutes(durationMinutes);
            var expectedCalendarSec = (to - from).TotalSeconds;

            var eventCount = rng.Next(0, 25);
            var events = new List<MachineStateEvent>(eventCount);
            for (var e = 0; e < eventCount; e++)
            {
                var offsetSec = rng.Next(-600, (int)expectedCalendarSec + 300);
                var st = states[rng.Next(states.Length)];
                events.Add(new MachineStateEvent("iny01", "linea1", st, from.AddSeconds(offsetSec)));
            }

            var planned = rng.NextDouble() < 0.5
                ? new[] { new PlannedStopWindow("linea1", from.AddMinutes(rng.Next(0, durationMinutes / 2)), from.AddMinutes(rng.Next(durationMinutes / 2, durationMinutes)), "PM") }
                : Array.Empty<PlannedStopWindow>();

            var profile = new MachineProfile("iny01", "linea1", IdealCycleTimeSeconds: 3.0 + (rng.NextDouble() * 10.0), MicrostopThresholdSeconds: rng.Next(30, 180));
            var intervals = MachineStateResolver.ResolveIntervals("iny01", "linea1", events, from, to, profile.MicrostopThresholdSeconds, planned);

            var good = rng.Next(0, 5000);
            var scrap = rng.Next(0, 500);
            var res = OeeCalculator.CalculateForMachine(profile, intervals, new ProductionDelta("iny01", from, to, good, scrap), from, to, "prop");

            Assert.InRange(res.Availability, 0.0, 1.0);
            Assert.InRange(res.Performance, 0.0, 1.0);
            Assert.InRange(res.Quality, 0.0, 1.0);
            Assert.InRange(res.Oee, 0.0, 1.0);

            var stateSum = res.RunningTimeSeconds + res.IdleTimeSeconds + res.PlannedStopTimeSeconds + res.UnplannedStopTimeSeconds + res.MicrostopTimeSeconds;
            Assert.InRange(Math.Abs(stateSum - expectedCalendarSec), 0.0, 0.05);
            Assert.InRange(Math.Abs(res.CalendarTimeSeconds - expectedCalendarSec), 0.0, 0.05);
        }
    }
}
