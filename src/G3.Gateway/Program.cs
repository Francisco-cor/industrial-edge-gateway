using G3.Gateway;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

if (args.Contains("--benchmark-f2-outage", StringComparer.OrdinalIgnoreCase))
{
    var exitCode = await OutageBenchmarkRunner.RunAsync();
    return exitCode;
}

var configPath = GetArg(args, "--config") ?? Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "config", "gateway.yaml");
var schemaPath = GetArg(args, "--schema") ?? Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "config", "gateway.schema.json");

if (!File.Exists(configPath) && File.Exists("config/gateway.yaml"))
{
    configPath = Path.GetFullPath("config/gateway.yaml");
}

if (!File.Exists(schemaPath) && File.Exists("config/gateway.schema.json"))
{
    schemaPath = Path.GetFullPath("config/gateway.schema.json");
}

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton(new GatewayOptions(Path.GetFullPath(configPath), Path.GetFullPath(schemaPath)));
builder.Services.AddSingleton<ITagSourceFactory, DefaultTagSourceFactory>();
builder.Services.AddHostedService<GatewayHostedService>();

var host = builder.Build();
await host.RunAsync();
return 0;

static string? GetArg(string[] args, string name)
{
    for (var i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return args[i + 1];
        }
    }

    return null;
}
