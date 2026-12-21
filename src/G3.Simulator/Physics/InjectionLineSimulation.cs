namespace G3.Simulator.Physics;

public enum MachineState
{
    Running = 0,
    Idle = 1,
    PlannedStop = 2,
    UnplannedStop = 3,
    Microstop = 4
}

public sealed record MachineTelemetry(
    string MachineId,
    MachineState State,
    double MotorVibrationRms,
    double MotorTemperatureC,
    double PumpTemperatureC,
    double PumpCurrentA,
    int GoodParts,
    int ScrapParts,
    double IdealCycleTimeSeconds,
    double LastCycleTimeSeconds,
    double RunningSeconds);

public sealed record PlantSnapshot(
    long Tick,
    TimeSpan SimulatedElapsed,
    DateTimeOffset TimestampUtc,
    MachineTelemetry Iny01,
    MachineTelemetry Iny02,
    MachineTelemetry Iny03,
    double[] BenchmarkDoubles,
    ushort[] BenchmarkRegisters);

public sealed record SimulationOptions
{
    public int Seed { get; init; } = 42;
    public double TimeScale { get; init; } = 1.0;
    public int BenchmarkOpcUaTags { get; init; }
    public int BenchmarkModbusRegisters { get; init; }
    public double BearingDegradationRatePerHour { get; init; } = 2.4;
    public double PumpTempDegradationRatePerHour { get; init; } = 12.0;
    public double PumpCurrentDegradationRatePerHour { get; init; } = 6.0;
}

/// <summary>
/// Deterministic physics simulator for a 3-machine injection molding line:
/// - iny01: gradual motor bearing degradation (vibration RMS &amp; temperature climb with noise), microstops, planned stop window.
/// - iny02: gradual hydraulic pump degradation (oil temp &amp; current climb with noise), microstops.
/// - iny03: healthy baseline reference machine.
/// </summary>
public sealed class InjectionLineSimulation
{
    private sealed class MachineRuntime
    {
        public required string Id { get; init; }
        public required double IdealCycleSec { get; init; }
        public required double BaseVibration { get; init; }
        public required double BaseMotorTemp { get; init; }
        public required double BasePumpTemp { get; init; }
        public required double BasePumpCurrent { get; init; }
        public required double ScrapProbability { get; init; }
        public required double MicrostopProbabilityPerSec { get; init; }
        public MachineState State { get; set; } = MachineState.Running;
        public double StateRemainingSec { get; set; }
        public double CycleProgressSec { get; set; }
        public double RunningSeconds { get; set; }
        public int GoodParts { get; set; }
        public int ScrapParts { get; set; }
        public double LastCycleTimeSec { get; set; }
        public double VibrationRms { get; set; }
        public double MotorTempC { get; set; }
        public double PumpTempC { get; set; }
        public double PumpCurrentA { get; set; }
    }

    private readonly SimulationOptions _options;
    private readonly Random _rng;
    private readonly MachineRuntime _iny01;
    private readonly MachineRuntime _iny02;
    private readonly MachineRuntime _iny03;
    private readonly double[] _benchDoubles;
    private readonly ushort[] _benchRegs;
    private readonly Lock _sync = new();

    private long _tick;
    private TimeSpan _simElapsed = TimeSpan.Zero;
    private PlantSnapshot _latest;

    public InjectionLineSimulation(SimulationOptions? options = null)
    {
        _options = options ?? new SimulationOptions();
        _rng = new Random(_options.Seed);

        _iny01 = new MachineRuntime
        {
            Id = "iny01",
            IdealCycleSec = 6.0,
            BaseVibration = 1.8,
            BaseMotorTemp = 45.0,
            BasePumpTemp = 42.0,
            BasePumpCurrent = 18.0,
            ScrapProbability = 0.025,
            MicrostopProbabilityPerSec = 0.0025,
            LastCycleTimeSec = 6.0,
            VibrationRms = 1.8,
            MotorTempC = 45.0,
            PumpTempC = 42.0,
            PumpCurrentA = 18.0
        };

        _iny02 = new MachineRuntime
        {
            Id = "iny02",
            IdealCycleSec = 8.0,
            BaseVibration = 1.6,
            BaseMotorTemp = 43.0,
            BasePumpTemp = 44.0,
            BasePumpCurrent = 19.5,
            ScrapProbability = 0.018,
            MicrostopProbabilityPerSec = 0.0018,
            LastCycleTimeSec = 8.0,
            VibrationRms = 1.6,
            MotorTempC = 43.0,
            PumpTempC = 44.0,
            PumpCurrentA = 19.5
        };

        _iny03 = new MachineRuntime
        {
            Id = "iny03",
            IdealCycleSec = 5.0,
            BaseVibration = 1.5,
            BaseMotorTemp = 41.0,
            BasePumpTemp = 40.0,
            BasePumpCurrent = 16.5,
            ScrapProbability = 0.01,
            MicrostopProbabilityPerSec = 0.001,
            LastCycleTimeSec = 5.0,
            VibrationRms = 1.5,
            MotorTempC = 41.0,
            PumpTempC = 40.0,
            PumpCurrentA = 16.5
        };

        _benchDoubles = new double[_options.BenchmarkOpcUaTags];
        _benchRegs = new ushort[_options.BenchmarkModbusRegisters];
        _latest = BuildSnapshot(DateTimeOffset.UtcNow);
    }

    public PlantSnapshot Current
    {
        get
        {
            lock (_sync)
            {
                return _latest;
            }
        }
    }

    public PlantSnapshot Step(TimeSpan wallDelta, DateTimeOffset? nowUtc = null)
    {
        lock (_sync)
        {
            var dt = Math.Max(0.001, wallDelta.TotalSeconds * _options.TimeScale);
            _tick++;
            _simElapsed += TimeSpan.FromSeconds(dt);
            var elapsedHours = _simElapsed.TotalHours;

            StepMachine(_iny01, dt, elapsedHours, bearingDegrading: true, pumpDegrading: false, plannedStopMinuteStart: 45, plannedStopMinuteEnd: 50);
            StepMachine(_iny02, dt, elapsedHours, bearingDegrading: false, pumpDegrading: true, plannedStopMinuteStart: 50, plannedStopMinuteEnd: 55);
            StepMachine(_iny03, dt, elapsedHours, bearingDegrading: false, pumpDegrading: false, plannedStopMinuteStart: 55, plannedStopMinuteEnd: 58);

            for (var i = 0; i < _benchDoubles.Length; i++)
            {
                _benchDoubles[i] = Math.Round(10.0 + (i % 50) + Math.Sin((_tick + i) * 0.25) * 5.0, 3);
            }

            for (var i = 0; i < _benchRegs.Length; i++)
            {
                _benchRegs[i] = (ushort)((_tick * 7 + i * 13) % 10000);
            }

            _latest = BuildSnapshot(nowUtc ?? DateTimeOffset.UtcNow);
            return _latest;
        }
    }

    private void StepMachine(
        MachineRuntime m,
        double dt,
        double elapsedHours,
        bool bearingDegrading,
        bool pumpDegrading,
        int plannedStopMinuteStart,
        int plannedStopMinuteEnd)
    {
        var minuteOfHour = (int)(_simElapsed.TotalMinutes % 60);
        if (minuteOfHour >= plannedStopMinuteStart && minuteOfHour < plannedStopMinuteEnd)
        {
            m.State = MachineState.PlannedStop;
            m.StateRemainingSec = 0;
        }
        else if (m.State == MachineState.PlannedStop)
        {
            m.State = MachineState.Running;
        }
        else if (m.State is MachineState.Microstop or MachineState.UnplannedStop)
        {
            m.StateRemainingSec -= dt;
            if (m.StateRemainingSec <= 0)
            {
                m.State = MachineState.Running;
                m.StateRemainingSec = 0;
            }
        }
        else if (m.State == MachineState.Running)
        {
            // Stochastic microstop (< 45 s)
            if (_rng.NextDouble() < m.MicrostopProbabilityPerSec * dt)
            {
                m.State = MachineState.Microstop;
                m.StateRemainingSec = 10.0 + (_rng.NextDouble() * 30.0);
            }
        }

        if (m.State == MachineState.Running)
        {
            m.RunningSeconds += dt;
            m.CycleProgressSec += dt;
            while (m.CycleProgressSec >= m.IdealCycleSec)
            {
                m.CycleProgressSec -= m.IdealCycleSec;
                m.LastCycleTimeSec = m.IdealCycleSec * (0.98 + (_rng.NextDouble() * 0.06));
                if (_rng.NextDouble() < m.ScrapProbability)
                {
                    m.ScrapParts++;
                }
                else
                {
                    m.GoodParts++;
                }
            }
        }

        var loadFactor = m.State == MachineState.Running ? 1.0 : 0.15;
        var bearingDrift = bearingDegrading ? elapsedHours * _options.BearingDegradationRatePerHour : 0.0;
        var pumpTempDrift = pumpDegrading ? elapsedHours * _options.PumpTempDegradationRatePerHour : 0.0;
        var pumpCurrentDrift = pumpDegrading ? elapsedHours * _options.PumpCurrentDegradationRatePerHour : 0.0;

        m.VibrationRms = Math.Max(0.1, (m.BaseVibration + bearingDrift) * loadFactor + (NextGaussian() * 0.18));
        m.MotorTempC = Math.Max(20.0, m.BaseMotorTemp + (bearingDrift * 3.5) + (loadFactor * 8.0) + (NextGaussian() * 0.35));
        m.PumpTempC = Math.Max(20.0, m.BasePumpTemp + pumpTempDrift + (loadFactor * 6.0) + (NextGaussian() * 0.4));
        m.PumpCurrentA = Math.Max(0.5, (m.BasePumpCurrent + pumpCurrentDrift) * loadFactor + (NextGaussian() * 0.3));
    }

    private double NextGaussian()
    {
        var u1 = 1.0 - _rng.NextDouble();
        var u2 = 1.0 - _rng.NextDouble();
        return Math.Sqrt(-2.0 * Math.Log(u1)) * Math.Sin(2.0 * Math.PI * u2);
    }

    private PlantSnapshot BuildSnapshot(DateTimeOffset timestampUtc)
    {
        return new PlantSnapshot(
            _tick,
            _simElapsed,
            timestampUtc,
            ToTelemetry(_iny01),
            ToTelemetry(_iny02),
            ToTelemetry(_iny03),
            (double[])_benchDoubles.Clone(),
            (ushort[])_benchRegs.Clone());
    }

    private static MachineTelemetry ToTelemetry(MachineRuntime m) =>
        new(
            m.Id,
            m.State,
            Math.Round(m.VibrationRms, 3),
            Math.Round(m.MotorTempC, 2),
            Math.Round(m.PumpTempC, 2),
            Math.Round(m.PumpCurrentA, 2),
            m.GoodParts,
            m.ScrapParts,
            m.IdealCycleSec,
            Math.Round(m.LastCycleTimeSec, 2),
            Math.Round(m.RunningSeconds, 1));
}
