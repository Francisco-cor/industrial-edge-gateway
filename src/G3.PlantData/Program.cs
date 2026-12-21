using G3.Historian.Storage;
using G3.PlantData.Benchmark;
using G3.PlantData.Endpoints;
using G3.PlantData.Services;

if (args.Contains("--benchmark-f3-historian", StringComparer.OrdinalIgnoreCase))
{
    var exitCode = await HistorianBenchmarkRunner.RunAsync();
    Environment.Exit(exitCode);
}

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddSingleton<PlantTopologyRegistry>();
builder.Services.AddSingleton<OeeQueryService>();

var provider = builder.Configuration["Historian:Provider"] ?? "Sqlite";
if (string.Equals(provider, "TimescaleDb", StringComparison.OrdinalIgnoreCase))
{
    var cs = builder.Configuration["Historian:TimescaleConnectionString"]
        ?? throw new InvalidOperationException("Historian:TimescaleConnectionString is required when Provider=TimescaleDb.");
    builder.Services.AddSingleton<IHistorianRepository>(sp =>
        new TimescaleHistorianRepository(cs, sp.GetRequiredService<ILogger<TimescaleHistorianRepository>>()));
}
else
{
    var sqlitePath = builder.Configuration["Historian:SqlitePath"] ?? "./g3-historian.db";
    builder.Services.AddSingleton<IHistorianRepository>(sp =>
        new SqliteHistorianRepository(sqlitePath, sp.GetRequiredService<ILogger<SqliteHistorianRepository>>()));
}

var unsEnabled = builder.Configuration.GetValue("Uns:Enabled", false);
var unsHost = builder.Configuration["Uns:Host"] ?? "127.0.0.1";
var unsPort = builder.Configuration.GetValue("Uns:Port", 1883);
var unsClientId = builder.Configuration["Uns:ClientId"] ?? "g3-plant-data-subscriber";
builder.Services.AddSingleton(new UnsSubscriberOptions(unsEnabled, unsHost, unsPort, unsClientId));
builder.Services.AddHostedService<UnsHistorianSubscriber>();

var app = builder.Build();

var historian = app.Services.GetRequiredService<IHistorianRepository>();
await historian.InitializeAsync();

app.MapOpenApi();
app.MapPlantDataEndpoints();

await app.RunAsync();

public partial class Program;
