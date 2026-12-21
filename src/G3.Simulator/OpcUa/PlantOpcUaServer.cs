using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using G3.Simulator.Physics;
using Opc.Ua;
using Opc.Ua.Configuration;
using Opc.Ua.Server;

namespace G3.Simulator.OpcUa;

internal sealed class PlantNodeManager : CustomNodeManager2
{
    private const string NamespaceUri = "urn:g3:plant-simulator";

    private readonly InjectionLineSimulation _simulation;
    private readonly ConcurrentDictionary<string, BaseDataVariableState> _variables = new(StringComparer.Ordinal);

    public PlantNodeManager(IServerInternal server, ApplicationConfiguration configuration, InjectionLineSimulation simulation)
        : base(server, configuration, NamespaceUri)
    {
        _simulation = simulation;
        SystemContext.NodeIdFactory = this;
    }

    public override void CreateAddressSpace(IDictionary<NodeId, IList<IReference>> externalReferences)
    {
        lock (Lock)
        {
            if (!externalReferences.TryGetValue(ObjectIds.ObjectsFolder, out var references))
            {
                references = new List<IReference>();
                externalReferences[ObjectIds.ObjectsFolder] = references;
            }

            var root = CreateFolder(null, "PlantLine1", "PlantLine1");
            root.AddReference(ReferenceTypes.Organizes, true, ObjectIds.ObjectsFolder);
            references.Add(new NodeStateReference(ReferenceTypes.Organizes, false, root.NodeId));

            var snap = _simulation.Current;
            RegisterMachine(root, snap.Iny01);
            RegisterMachine(root, snap.Iny02);
            RegisterMachine(root, snap.Iny03);

            if (snap.BenchmarkDoubles.Length > 0)
            {
                var benchFolder = CreateFolder(root, "bench", "Benchmark");
                for (var i = 0; i < snap.BenchmarkDoubles.Length; i++)
                {
                    var key = $"bench.tag_{i:D3}";
                    CreateVariable(benchFolder, key, key, DataTypeIds.Double, snap.BenchmarkDoubles[i], snap.TimestampUtc.UtcDateTime);
                }
            }

            AddPredefinedNode(SystemContext, root);
        }
    }

    public void UpdateFromSnapshot(PlantSnapshot snap)
    {
        var ts = snap.TimestampUtc.UtcDateTime;
        lock (Lock)
        {
            UpdateMachine(snap.Iny01, ts);
            UpdateMachine(snap.Iny02, ts);
            UpdateMachine(snap.Iny03, ts);

            for (var i = 0; i < snap.BenchmarkDoubles.Length; i++)
            {
                SetVar($"bench.tag_{i:D3}", snap.BenchmarkDoubles[i], ts);
            }
        }
    }

    private void RegisterMachine(FolderState parent, MachineTelemetry m)
    {
        var folder = CreateFolder(parent, m.MachineId, m.MachineId);
        var ts = DateTime.UtcNow;

        CreateVariable(folder, $"{m.MachineId}.state", "state", DataTypeIds.String, m.State.ToString().ToUpperInvariant(), ts);
        CreateVariable(folder, $"{m.MachineId}.motor.vibration_rms", "motor.vibration_rms", DataTypeIds.Double, m.MotorVibrationRms, ts);
        CreateVariable(folder, $"{m.MachineId}.motor.temperature_c", "motor.temperature_c", DataTypeIds.Double, m.MotorTemperatureC, ts);
        CreateVariable(folder, $"{m.MachineId}.pump.temperature_c", "pump.temperature_c", DataTypeIds.Double, m.PumpTemperatureC, ts);
        CreateVariable(folder, $"{m.MachineId}.pump.current_a", "pump.current_a", DataTypeIds.Double, m.PumpCurrentA, ts);
        CreateVariable(folder, $"{m.MachineId}.good_parts", "good_parts", DataTypeIds.Int32, m.GoodParts, ts);
        CreateVariable(folder, $"{m.MachineId}.scrap_parts", "scrap_parts", DataTypeIds.Int32, m.ScrapParts, ts);
    }

    private void UpdateMachine(MachineTelemetry m, DateTime utcTimestamp)
    {
        SetVar($"{m.MachineId}.state", m.State.ToString().ToUpperInvariant(), utcTimestamp);
        SetVar($"{m.MachineId}.motor.vibration_rms", m.MotorVibrationRms, utcTimestamp);
        SetVar($"{m.MachineId}.motor.temperature_c", m.MotorTemperatureC, utcTimestamp);
        SetVar($"{m.MachineId}.pump.temperature_c", m.PumpTemperatureC, utcTimestamp);
        SetVar($"{m.MachineId}.pump.current_a", m.PumpCurrentA, utcTimestamp);
        SetVar($"{m.MachineId}.good_parts", m.GoodParts, utcTimestamp);
        SetVar($"{m.MachineId}.scrap_parts", m.ScrapParts, utcTimestamp);
    }

    private void SetVar(string nodeKey, object value, DateTime utcTimestamp)
    {
        if (_variables.TryGetValue(nodeKey, out var variable))
        {
            variable.Value = value;
            variable.Timestamp = utcTimestamp;
            variable.StatusCode = StatusCodes.Good;
            variable.ClearChangeMasks(SystemContext, false);
        }
    }

    private FolderState CreateFolder(NodeState? parent, string id, string name)
    {
        var folder = new FolderState(parent)
        {
            SymbolicName = name,
            ReferenceTypeId = ReferenceTypes.Organizes,
            TypeDefinitionId = ObjectTypeIds.FolderType,
            NodeId = new NodeId(id, NamespaceIndex),
            BrowseName = new QualifiedName(name, NamespaceIndex),
            DisplayName = new LocalizedText("en", name),
            WriteMask = AttributeWriteMask.None,
            UserWriteMask = AttributeWriteMask.None,
            EventNotifier = EventNotifiers.None
        };

        parent?.AddChild(folder);
        return folder;
    }

    private void CreateVariable(NodeState parent, string id, string name, NodeId dataType, object initialValue, DateTime utcTimestamp)
    {
        var variable = new BaseDataVariableState(parent)
        {
            SymbolicName = name,
            ReferenceTypeId = ReferenceTypes.Organizes,
            TypeDefinitionId = VariableTypeIds.BaseDataVariableType,
            NodeId = new NodeId(id, NamespaceIndex),
            BrowseName = new QualifiedName(name, NamespaceIndex),
            DisplayName = new LocalizedText("en", name),
            DataType = dataType,
            ValueRank = ValueRanks.Scalar,
            AccessLevel = AccessLevels.CurrentRead,
            UserAccessLevel = AccessLevels.CurrentRead,
            Historizing = false,
            Value = initialValue,
            StatusCode = StatusCodes.Good,
            Timestamp = utcTimestamp
        };

        parent.AddChild(variable);
        _variables[id] = variable;
    }
}

internal sealed class PlantStandardServer : StandardServer
{
    private readonly InjectionLineSimulation _simulation;
    private PlantNodeManager? _nodeManager;

    public PlantStandardServer(InjectionLineSimulation simulation)
    {
        _simulation = simulation;
    }

    protected override MasterNodeManager CreateMasterNodeManager(IServerInternal server, ApplicationConfiguration configuration)
    {
        _nodeManager = new PlantNodeManager(server, configuration, _simulation);
        return new MasterNodeManager(server, configuration, null, _nodeManager);
    }

    public void PublishSnapshot(PlantSnapshot snapshot)
    {
        _nodeManager?.UpdateFromSnapshot(snapshot);
    }
}

/// <summary>
/// Real OPC UA Server (OPC Foundation UA-.NETStandard) exposing the injection-line simulation
/// with real MonitoredItem subscription support and clean Start/Stop for reconnection tests.
/// </summary>
public sealed class PlantOpcUaServer : IAsyncDisposable
{
    private readonly InjectionLineSimulation _simulation;
    private readonly string _pkiRoot;
    private int _port;
    private PlantStandardServer? _server;

    public int Port => _port;
    public string EndpointUrl => $"opc.tcp://127.0.0.1:{_port}/G3/PlantSimulator";
    public bool IsRunning => _server is not null;

    public PlantOpcUaServer(InjectionLineSimulation simulation, int port = 4840, string? pkiRoot = null)
    {
        _simulation = simulation;
        _port = port;
        _pkiRoot = pkiRoot ?? Path.Combine(Path.GetTempPath(), "g3-opcua-sim-pki", Guid.NewGuid().ToString("N"));
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        if (_server is not null)
        {
            return;
        }

        if (_port == 0)
        {
            _port = ReserveFreeTcpPort();
        }

        Directory.CreateDirectory(_pkiRoot);
        var telemetry = DefaultTelemetry.Create(_ => { });
        var config = BuildConfiguration(EndpointUrl, _pkiRoot, telemetry);
        await config.ValidateAsync(ApplicationType.Server, cancellationToken);

        var application = new ApplicationInstance(config, telemetry)
        {
            ApplicationName = "G3.PlantSimulator",
            ApplicationType = ApplicationType.Server
        };

        await application.CheckApplicationInstanceCertificatesAsync(silent: true, lifeTimeInMonths: 12, ct: cancellationToken);

        var server = new PlantStandardServer(_simulation);
        await application.StartAsync(server);
        _server = server;
        _server.PublishSnapshot(_simulation.Current);
    }

    public void PublishSnapshot(PlantSnapshot snapshot)
    {
        _server?.PublishSnapshot(snapshot);
    }

    public async Task StopAsync()
    {
        if (_server is null)
        {
            return;
        }

        try
        {
            await _server.StopAsync();
            _server.Dispose();
        }
        finally
        {
            _server = null;
        }
    }

    private static int ReserveFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static ApplicationConfiguration BuildConfiguration(string endpointUrl, string pkiRoot, ITelemetryContext telemetry)
    {
        return new ApplicationConfiguration(telemetry)
        {
            ApplicationName = "G3.PlantSimulator",
            ApplicationUri = $"urn:{Dns.GetHostName()}:G3:PlantSimulator",
            ProductUri = "urn:g3:plant-simulator",
            ApplicationType = ApplicationType.Server,
            SecurityConfiguration = new SecurityConfiguration
            {
                ApplicationCertificate = new CertificateIdentifier
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pkiRoot, "own"),
                    SubjectName = "CN=G3.PlantSimulator, O=G3"
                },
                TrustedIssuerCertificates = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pkiRoot, "issuers")
                },
                TrustedPeerCertificates = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pkiRoot, "trusted")
                },
                RejectedCertificateStore = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pkiRoot, "rejected")
                },
                AutoAcceptUntrustedCertificates = true,
                AddAppCertToTrustedStore = true
            },
            TransportConfigurations = [],
            TransportQuotas = new TransportQuotas { OperationTimeout = 15_000 },
            ServerConfiguration = new ServerConfiguration
            {
                BaseAddresses = { endpointUrl },
                MinRequestThreadCount = 5,
                MaxRequestThreadCount = 100,
                MaxQueuedRequestCount = 200,
                MaxSessionCount = 50,
                MinSessionTimeout = 5_000,
                MaxSessionTimeout = 60_000,
                MaxSubscriptionCount = 100,
                MaxPublishRequestCount = 200,
                MinPublishingInterval = 50,
                MaxPublishingInterval = 60_000,
                PublishingResolution = 50,
                SecurityPolicies =
                [
                    new ServerSecurityPolicy
                    {
                        SecurityMode = MessageSecurityMode.None,
                        SecurityPolicyUri = SecurityPolicies.None
                    }
                ],
                UserTokenPolicies =
                [
                    new UserTokenPolicy(UserTokenType.Anonymous)
                ]
            },
            DisableHiResClock = false
        };
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        try
        {
            if (Directory.Exists(_pkiRoot))
            {
                Directory.Delete(_pkiRoot, recursive: true);
            }
        }
        catch
        {
            // Best-effort cleanup of temp certs.
        }
    }
}
