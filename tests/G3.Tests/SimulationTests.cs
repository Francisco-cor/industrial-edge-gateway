using G3.Simulator.Physics;
using Xunit;

namespace G3.Tests;

public sealed class SimulationTests
{
    [Fact]
    public void FixedSeedProducesReproducibleSnapshots()
    {
        var opts = new SimulationOptions { Seed = 1337, TimeScale = 10.0 };
        var simA = new InjectionLineSimulation(opts);
        var simB = new InjectionLineSimulation(opts);
        var ts = new DateTimeOffset(2026, 12, 21, 0, 0, 0, TimeSpan.Zero);

        PlantSnapshot snapA = simA.Current;
        PlantSnapshot snapB = simB.Current;

        for (var i = 0; i < 200; i++)
        {
            snapA = simA.Step(TimeSpan.FromSeconds(1), ts.AddSeconds(i));
            snapB = simB.Step(TimeSpan.FromSeconds(1), ts.AddSeconds(i));
        }

        Assert.Equal(snapA.Iny01, snapB.Iny01);
        Assert.Equal(snapA.Iny02, snapB.Iny02);
        Assert.Equal(snapA.Iny03, snapB.Iny03);
    }

    [Fact]
    public void BearingAndPumpDegradeOverSimulatedHoursWhilePartsAccumulate()
    {
        var sim = new InjectionLineSimulation(new SimulationOptions { Seed = 42, TimeScale = 60.0 });
        var initial = sim.Step(TimeSpan.FromSeconds(1));

        var sawPlannedStop = false;
        PlantSnapshot latest = initial;
        // 180 ticks * 60 s = 3 simulated hours
        for (var i = 0; i < 180; i++)
        {
            latest = sim.Step(TimeSpan.FromSeconds(1));
            if (latest.Iny01.State == MachineState.PlannedStop)
            {
                sawPlannedStop = true;
            }
        }

        // Advance past any stop window so machines are running under load
        while (latest.Iny01.State != MachineState.Running || latest.Iny02.State != MachineState.Running)
        {
            latest = sim.Step(TimeSpan.FromSeconds(1));
        }

        Assert.True(sawPlannedStop, "Expected planned stop window to occur within 3 simulated hours.");
        Assert.True(latest.Iny01.MotorVibrationRms > initial.Iny01.MotorVibrationRms + 4.0,
            $"Expected bearing degradation on iny01: initial={initial.Iny01.MotorVibrationRms}, latest={latest.Iny01.MotorVibrationRms}");
        Assert.True(latest.Iny02.PumpTemperatureC > initial.Iny02.PumpTemperatureC + 20.0,
            $"Expected pump temperature rise on iny02: initial={initial.Iny02.PumpTemperatureC}, latest={latest.Iny02.PumpTemperatureC}");
        Assert.True(latest.Iny02.PumpCurrentA > initial.Iny02.PumpCurrentA + 10.0,
            $"Expected pump current rise on iny02: initial={initial.Iny02.PumpCurrentA}, latest={latest.Iny02.PumpCurrentA}");
        Assert.True(latest.Iny01.GoodParts > 100);
        Assert.True(latest.Iny01.ScrapParts > 0);
    }
}
