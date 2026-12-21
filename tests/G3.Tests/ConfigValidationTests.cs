using G3.Core.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace G3.Tests;

public sealed class ConfigValidationTests
{
    private static string RepoRoot => Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", ".."));
    private static string SchemaPath => Path.Combine(RepoRoot, "config", "gateway.schema.json");
    private static string SampleConfigPath => Path.Combine(RepoRoot, "config", "gateway.yaml");

    [Fact]
    public void RepositoryGatewayYamlPassesJsonSchemaAndSemanticValidation()
    {
        var loader = GatewayConfigLoader.FromSchemaFile(SchemaPath);
        var result = loader.LoadFromFile(SampleConfigPath);

        Assert.True(result.IsValid, string.Join(Environment.NewLine, result.Errors));
        Assert.NotNull(result.Config);
        Assert.Equal(2, result.Config.Sources.Count);
        Assert.True(result.Config.Tags.Count >= 10);
    }

    [Fact]
    public void RejectsUnknownSourceReferenceAndInvalidIsa95Path()
    {
        var loader = GatewayConfigLoader.FromSchemaFile(SchemaPath);
        const string badYaml = """
            gatewayId: gw-test
            mqtt:
              host: 127.0.0.1
              port: 1883
              clientId: test-client
            sources:
              - name: plc-1
                type: modbus
                host: 127.0.0.1
                port: 5020
            tags:
              - path: too/short
                source: missing-source
                address: "10"
                dataType: UInt16
            """;

        var result = loader.LoadFromYaml(badYaml);
        Assert.False(result.IsValid);
        Assert.NotEmpty(result.Errors);
    }

    [Fact]
    public void HotReloadAcceptsValidEditAndRejectsInvalidEditKeepingLastGoodConfig()
    {
        var tempFile = Path.Combine(Path.GetTempPath(), $"g3-config-test-{Guid.NewGuid():N}.yaml");
        try
        {
            File.Copy(SampleConfigPath, tempFile, overwrite: true);
            var loader = GatewayConfigLoader.FromSchemaFile(SchemaPath);

            using var watcher = new GatewayConfigWatcher(
                tempFile,
                loader,
                NullLogger<GatewayConfigWatcher>.Instance,
                debounce: TimeSpan.FromMilliseconds(50));

            var initialGatewayId = watcher.CurrentConfig.GatewayId;
            var reloaded = false;
            var rejected = false;
            watcher.ConfigReloaded += _ => reloaded = true;
            watcher.ConfigReloadRejected += _ => rejected = true;

            // 1. Valid edit
            var updatedYaml = File.ReadAllText(tempFile).Replace(initialGatewayId, "gw-hot-reloaded-02", StringComparison.Ordinal);
            File.WriteAllText(tempFile, updatedYaml);
            Assert.True(watcher.TryReload());
            Assert.True(reloaded);
            Assert.Equal("gw-hot-reloaded-02", watcher.CurrentConfig.GatewayId);

            // 2. Invalid edit -> must be rejected and keep "gw-hot-reloaded-02"
            File.WriteAllText(tempFile, "gatewayId: gw-broken\nunknownField: 123\n");
            Assert.False(watcher.TryReload());
            Assert.True(rejected);
            Assert.Equal("gw-hot-reloaded-02", watcher.CurrentConfig.GatewayId);
        }
        finally
        {
            if (File.Exists(tempFile))
            {
                File.Delete(tempFile);
            }
        }
    }
}
