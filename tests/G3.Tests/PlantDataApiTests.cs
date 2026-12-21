using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Historian.Oee;
using G3.Historian.Storage;
using G3.PlantData.Endpoints;
using G3.PlantData.Services;
using G3.Sparkplug;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet.Server;
using Xunit;

namespace G3.Tests;

public sealed class PlantDataApiTests
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    [Fact]
    public async Task ExposesOpenApiAndAllFourV1EndpointsAccurately()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-plantdata-api-{Guid.NewGuid():N}.db");
        try
        {
            await using var factory = CreateFactory(dbPath, unsEnabled: false, mqttPort: 1883);
            using var client = factory.CreateClient();

            // Seed historian through DI repository
            var repo = factory.Services.GetRequiredService<IHistorianRepository>();
            var t0 = new DateTimeOffset(2026, 12, 21, 6, 0, 0, TimeSpan.Zero);
            var tEnd = t0.AddHours(2);

            await repo.WriteStateEventsAsync(
            [
                new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, t0),
                new MachineStateEvent("iny01", "linea1", OeeMachineState.UnplannedStop, t0.AddMinutes(30), "Nozzle jam"),
                new MachineStateEvent("iny01", "linea1", OeeMachineState.Running, t0.AddMinutes(31)), // 60s -> MICROSTOP!
                new MachineStateEvent("iny02", "linea1", OeeMachineState.Running, t0),
                new MachineStateEvent("iny03", "linea1", OeeMachineState.Running, t0)
            ]);

            await repo.WriteSamplesAsync(
            [
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/piezas_buenas", Value = 0, Quality = SampleQuality.Good, SourceTimestamp = t0, ServerTimestamp = t0, Seq = 1 },
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/piezas_buenas", Value = 1100, Quality = SampleQuality.Good, SourceTimestamp = tEnd.AddSeconds(-1), ServerTimestamp = tEnd, Seq = 2 },
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/piezas_scrap", Value = 0, Quality = SampleQuality.Good, SourceTimestamp = t0, ServerTimestamp = t0, Seq = 1 },
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/piezas_scrap", Value = 20, Quality = SampleQuality.Good, SourceTimestamp = tEnd.AddSeconds(-1), ServerTimestamp = tEnd, Seq = 2 },
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms", Value = 2.4, Quality = SampleQuality.Good, SourceTimestamp = t0.AddMinutes(5), ServerTimestamp = t0.AddMinutes(5), Seq = 1 },
                new Sample { TagPath = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms", Value = 2.8, Quality = SampleQuality.Good, SourceTimestamp = t0.AddMinutes(5).AddSeconds(30), ServerTimestamp = t0.AddMinutes(5).AddSeconds(30), Seq = 2 }
            ]);

            // 1. OpenAPI document
            var openApiResp = await client.GetAsync("/openapi/v1.json");
            Assert.Equal(HttpStatusCode.OK, openApiResp.StatusCode);
            var openApiJson = await openApiResp.Content.ReadAsStringAsync();
            Assert.Contains("/v1/oee", openApiJson, StringComparison.Ordinal);
            Assert.Contains("/v1/losses", openApiJson, StringComparison.Ordinal);

            var fromStr = Uri.EscapeDataString(t0.ToString("O"));
            var toStr = Uri.EscapeDataString(tEnd.ToString("O"));

            // 2. GET /v1/oee?line=linea1&from=&to=&granularity=hour
            var oeeResp = await client.GetFromJsonAsync<LineOeeResponse>($"/v1/oee?line=linea1&from={fromStr}&to={toStr}&granularity=hour", JsonOptions);
            Assert.NotNull(oeeResp);
            Assert.Equal("linea1", oeeResp.Line);
            Assert.Equal(2, oeeResp.Buckets.Count);
            Assert.InRange(oeeResp.Summary.Oee, 0.0, 1.0);
            Assert.Equal(1100, oeeResp.Summary.GoodParts);
            Assert.Equal(20, oeeResp.Summary.ScrapParts);

            // 3. GET /v1/machines/iny01/states?from=&to= (verifies 60s stop classified as MICROSTOP!)
            var statesResp = await client.GetFromJsonAsync<MachineStatesResponse>($"/v1/machines/iny01/states?from={fromStr}&to={toStr}", JsonOptions);
            Assert.NotNull(statesResp);
            Assert.Equal("iny01", statesResp.MachineId);
            Assert.Contains(statesResp.States, s => s.State == OeeMachineState.Microstop && Math.Abs(s.DurationSeconds - 60.0) < 0.1);

            // 4. GET /v1/tags/{path}/samples?from=&to=&agg=avg&bucket=1m (unencoded ISA-95 path)
            var samplesResp = await client.GetFromJsonAsync<TagSamplesResponse>(
                $"/v1/tags/acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms/samples?from={fromStr}&to={toStr}&agg=avg&bucket=1m",
                JsonOptions);
            Assert.NotNull(samplesResp);
            Assert.Single(samplesResp.Samples);
            Assert.Equal(2.6, samplesResp.Samples[0].Value, precision: 4);

            // 5. GET /v1/losses?line=linea1&from=&to=
            var lossesResp = await client.GetFromJsonAsync<LineLossesResponse>($"/v1/losses?line=linea1&from={fromStr}&to={toStr}", JsonOptions);
            Assert.NotNull(lossesResp);
            Assert.Equal(3, lossesResp.ByMachine.Count);
            Assert.Equal(60.0, lossesResp.TotalLosses.IdlingAndMinorStopsSeconds, precision: 2);
        }
        finally
        {
            CleanupSqliteFiles(dbPath);
        }
    }

    [Fact]
    public async Task UnsSubscriberIngestsSparkplugBirthAndDataIntoPlantDataApi()
    {
        var dbPath = Path.Combine(Path.GetTempPath(), $"g3-plantdata-uns-{Guid.NewGuid():N}.db");
        var mqttPort = ReserveFreeTcpPort();
        using var mqttServer = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        try
        {
            await using var factory = CreateFactory(dbPath, unsEnabled: true, mqttPort: mqttPort);
            using var client = factory.CreateClient();

            // Wait briefly for UnsHistorianSubscriber to connect and subscribe to spBv1.0/#
            await Task.Delay(300);

            var tags = new List<TagDefinition>
            {
                new()
                {
                    Path = "acme/laguna/moldeo/linea1/iny01/estado",
                    Source = "plc-opcua",
                    Address = "ns=2;s=iny01.state",
                    DataType = TagDataType.String
                },
                new()
                {
                    Path = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms",
                    Source = "plc-opcua",
                    Address = "ns=2;s=iny01.motor.vibration_rms",
                    DataType = TagDataType.Float64,
                    Unit = "mm/s",
                    G1AssetCode = "ASSET-INY-01-MOT"
                }
            };

            await using var edgeNode = new SparkplugEdgeNodePublisher(
                new MqttConfig { Host = "127.0.0.1", Port = mqttPort, ClientId = "g3-test-edge-to-plantdata", Protocol = "sparkplugb" },
                new SparkplugConfig { UseAliases = true },
                tags,
                NullLogger<SparkplugEdgeNodePublisher>.Instance);

            await edgeNode.ConnectAsync(CancellationToken.None);
            var ts = new DateTimeOffset(2026, 12, 21, 8, 15, 0, TimeSpan.Zero);

            await edgeNode.PublishBatchAsync(
            [
                new Sample { TagPath = tags[0].Path, Value = "RUNNING", Quality = SampleQuality.Good, SourceTimestamp = ts, ServerTimestamp = ts, Seq = 1 },
                new Sample { TagPath = tags[1].Path, Value = 3.75, Quality = SampleQuality.Good, SourceTimestamp = ts, ServerTimestamp = ts, Seq = 1, Unit = "mm/s", G1AssetCode = "ASSET-INY-01-MOT" }
            ], CancellationToken.None);

            // Poll API until ingested by UnsHistorianSubscriber
            var fromStr = Uri.EscapeDataString(ts.AddMinutes(-1).ToString("O"));
            var toStr = Uri.EscapeDataString(ts.AddMinutes(5).ToString("O"));
            TagSamplesResponse? samplesResp = null;

            var deadline = DateTimeOffset.UtcNow.AddSeconds(8);
            while (DateTimeOffset.UtcNow < deadline)
            {
                samplesResp = await client.GetFromJsonAsync<TagSamplesResponse>(
                    $"/v1/tags/acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms/samples?from={fromStr}&to={toStr}&agg=last&bucket=1m",
                    JsonOptions);
                if (samplesResp is { Samples.Count: > 0 })
                {
                    break;
                }

                await Task.Delay(100);
            }

            Assert.NotNull(samplesResp);
            Assert.Single(samplesResp.Samples);
            Assert.Equal(3.75, samplesResp.Samples[0].Value, precision: 3);

            var statesResp = await client.GetFromJsonAsync<MachineStatesResponse>($"/v1/machines/iny01/states?from={fromStr}&to={toStr}", JsonOptions);
            Assert.NotNull(statesResp);
            Assert.Contains(statesResp.States, s => s.State == OeeMachineState.Running);
        }
        finally
        {
            await mqttServer.StopAsync();
            CleanupSqliteFiles(dbPath);
        }
    }

    private static WebApplicationFactory<Program> CreateFactory(string dbPath, bool unsEnabled, int mqttPort) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseSetting("Historian:Provider", "Sqlite");
            builder.UseSetting("Historian:SqlitePath", dbPath);
            builder.UseSetting("Uns:Enabled", unsEnabled ? "true" : "false");
            builder.UseSetting("Uns:Host", "127.0.0.1");
            builder.UseSetting("Uns:Port", mqttPort.ToString(System.Globalization.CultureInfo.InvariantCulture));
            builder.UseSetting("Uns:ClientId", $"plantdata-test-{Guid.NewGuid():N}");
        });

    private static int ReserveFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static void CleanupSqliteFiles(string dbPath)
    {
        foreach (var p in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
        {
            try { if (File.Exists(p)) { File.Delete(p); } } catch { }
        }
    }
}
