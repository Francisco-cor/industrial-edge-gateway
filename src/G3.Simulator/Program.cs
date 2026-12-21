using G3.Simulator.Modbus;
using G3.Simulator.OpcUa;
using G3.Simulator.Physics;
using MQTTnet.Server;

var opcUaPort = GetIntArg(args, "--opcua-port", 4840);
var modbusPort = GetIntArg(args, "--modbus-port", 5020);
var mqttPort = GetIntArg(args, "--mqtt-port", 1883);
var seed = GetIntArg(args, "--seed", 42);
var tickMs = GetIntArg(args, "--tick-ms", 250);
var timeScale = GetDoubleArg(args, "--time-scale", 1.0);
var withMqtt = args.Contains("--with-mqtt", StringComparer.OrdinalIgnoreCase);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var simulation = new InjectionLineSimulation(new SimulationOptions
{
    Seed = seed,
    TimeScale = timeScale
});

await using var opcUaServer = new PlantOpcUaServer(simulation, opcUaPort);
await using var modbusServer = new PlantModbusServer(simulation, modbusPort);
MqttServer? mqttServer = null;

await opcUaServer.StartAsync(cts.Token);
await modbusServer.StartAsync(cts.Token);

if (withMqtt)
{
    var mqttFactory = new MqttServerFactory();
    var mqttOptions = new MqttServerOptionsBuilder()
        .WithDefaultEndpoint()
        .WithDefaultEndpointPort(mqttPort)
        .Build();
    mqttServer = mqttFactory.CreateMqttServer(mqttOptions);
    await mqttServer.StartAsync();
    Console.WriteLine($"[G3.Simulator] Embedded MQTT broker listening on tcp://127.0.0.1:{mqttPort}");
}

Console.WriteLine($"[G3.Simulator] OPC UA Server listening on {opcUaServer.EndpointUrl}");
Console.WriteLine($"[G3.Simulator] Modbus TCP Server listening on tcp://127.0.0.1:{modbusServer.BoundPort}");
Console.WriteLine($"[G3.Simulator] Deterministic seed={seed}, tick={tickMs}ms, timeScale={timeScale}x. Press Ctrl+C to stop.");

using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(tickMs));
try
{
    while (await timer.WaitForNextTickAsync(cts.Token))
    {
        var snap = simulation.Step(TimeSpan.FromMilliseconds(tickMs));
        opcUaServer.PublishSnapshot(snap);

        if (snap.Tick % Math.Max(1, 2000 / tickMs) == 0)
        {
            Console.WriteLine(
                $"[{snap.TimestampUtc:HH:mm:ss}] iny01={snap.Iny01.State} vib={snap.Iny01.MotorVibrationRms:F2}mm/s parts={snap.Iny01.GoodParts}/{snap.Iny01.ScrapParts} | " +
                $"iny02={snap.Iny02.State} pumpT={snap.Iny02.PumpTemperatureC:F1}C I={snap.Iny02.PumpCurrentA:F1}A | " +
                $"iny03={snap.Iny03.State} parts={snap.Iny03.GoodParts}");
        }
    }
}
catch (OperationCanceledException)
{
    // Clean shutdown.
}
finally
{
    if (mqttServer is not null)
    {
        await mqttServer.StopAsync();
        mqttServer.Dispose();
    }
}

static int GetIntArg(string[] args, string name, int defaultValue)
{
    for (var i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase) &&
            int.TryParse(args[i + 1], out var parsed))
        {
            return parsed;
        }
    }

    return defaultValue;
}

static double GetDoubleArg(string[] args, string name, double defaultValue)
{
    for (var i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase) &&
            double.TryParse(args[i + 1], out var parsed))
        {
            return parsed;
        }
    }

    return defaultValue;
}
