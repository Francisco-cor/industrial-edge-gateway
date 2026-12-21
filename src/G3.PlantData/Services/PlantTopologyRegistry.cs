using G3.Historian.Oee;

namespace G3.PlantData.Services;

public sealed record MachineTagBinding(
    MachineProfile Profile,
    string StateTagPath,
    string GoodPartsTagPath,
    string ScrapPartsTagPath);

/// <summary>
/// Holds production line topology, machine profiles (ideal cycle times &amp; microstop thresholds),
/// tag bindings, and shift/planned-stop calendar for OEE calculations.
/// </summary>
public sealed class PlantTopologyRegistry
{
    private readonly Dictionary<string, MachineTagBinding> _machinesById;
    private readonly Dictionary<string, MachineTagBinding> _machinesByStateTag;

    public ShiftCalendar Calendar { get; }

    public PlantTopologyRegistry()
        : this(CreateDefaultLine1Topology(), new ShiftCalendar())
    {
    }

    public PlantTopologyRegistry(
        IEnumerable<MachineTagBinding>? machines,
        ShiftCalendar? calendar = null)
    {
        var list = machines?.ToList();
        if (list is null || list.Count == 0)
        {
            list = CreateDefaultLine1Topology();
        }

        _machinesById = list.ToDictionary(m => m.Profile.MachineId, StringComparer.OrdinalIgnoreCase);
        _machinesByStateTag = list.ToDictionary(m => m.StateTagPath, StringComparer.OrdinalIgnoreCase);
        Calendar = calendar ?? new ShiftCalendar();
    }

    public IReadOnlyList<MachineTagBinding> GetMachinesForLine(string lineId) =>
        _machinesById.Values
            .Where(m => string.Equals(m.Profile.LineId, lineId, StringComparison.OrdinalIgnoreCase))
            .OrderBy(m => m.Profile.MachineId, StringComparer.OrdinalIgnoreCase)
            .ToList();

    public MachineTagBinding? GetMachine(string machineId) =>
        _machinesById.GetValueOrDefault(machineId);

    public MachineTagBinding? FindByStateTag(string tagPath) =>
        _machinesByStateTag.GetValueOrDefault(tagPath);

    public static List<MachineTagBinding> CreateDefaultLine1Topology() =>
    [
        new MachineTagBinding(
            new MachineProfile("iny01", "linea1", IdealCycleTimeSeconds: 6.0, MicrostopThresholdSeconds: 120.0),
            "acme/laguna/moldeo/linea1/iny01/estado",
            "acme/laguna/moldeo/linea1/iny01/piezas_buenas",
            "acme/laguna/moldeo/linea1/iny01/piezas_scrap"),
        new MachineTagBinding(
            new MachineProfile("iny02", "linea1", IdealCycleTimeSeconds: 8.0, MicrostopThresholdSeconds: 120.0),
            "acme/laguna/moldeo/linea1/iny02/estado_codigo",
            "acme/laguna/moldeo/linea1/iny02/piezas_buenas",
            "acme/laguna/moldeo/linea1/iny02/piezas_scrap"),
        new MachineTagBinding(
            new MachineProfile("iny03", "linea1", IdealCycleTimeSeconds: 5.0, MicrostopThresholdSeconds: 120.0),
            "acme/laguna/moldeo/linea1/iny03/estado",
            "acme/laguna/moldeo/linea1/iny03/piezas_buenas",
            "acme/laguna/moldeo/linea1/iny03/piezas_scrap")
    ];
}
