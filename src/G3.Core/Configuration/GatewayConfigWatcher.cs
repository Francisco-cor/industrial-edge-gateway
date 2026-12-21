using Microsoft.Extensions.Logging;

namespace G3.Core.Configuration;

/// <summary>
/// Watches a YAML gateway config file for hot reload without restarting the service.
/// Invalid edits are rejected and logged while preserving the last known good configuration.
/// </summary>
public sealed class GatewayConfigWatcher : IDisposable
{
    private readonly string _yamlPath;
    private readonly GatewayConfigLoader _loader;
    private readonly ILogger<GatewayConfigWatcher> _logger;
    private readonly TimeSpan _debounce;
    private readonly FileSystemWatcher _watcher;
    private readonly Lock _sync = new();
    private CancellationTokenSource? _debounceCts;
    private GatewayConfig _currentConfig;
    private bool _disposed;

    public event Action<GatewayConfig>? ConfigReloaded;
    public event Action<IReadOnlyList<string>>? ConfigReloadRejected;

    public GatewayConfig CurrentConfig
    {
        get
        {
            lock (_sync)
            {
                return _currentConfig;
            }
        }
    }

    public GatewayConfigWatcher(
        string yamlPath,
        GatewayConfigLoader loader,
        ILogger<GatewayConfigWatcher> logger,
        TimeSpan? debounce = null)
    {
        _yamlPath = Path.GetFullPath(yamlPath);
        _loader = loader;
        _logger = logger;
        _debounce = debounce ?? TimeSpan.FromMilliseconds(250);

        var initial = _loader.LoadFromFile(_yamlPath);
        if (!initial.IsValid || initial.Config is null)
        {
            throw new InvalidOperationException(
                $"Initial gateway configuration '{_yamlPath}' is invalid:{Environment.NewLine}{string.Join(Environment.NewLine, initial.Errors)}");
        }

        _currentConfig = initial.Config;

        var dir = Path.GetDirectoryName(_yamlPath) ?? ".";
        var file = Path.GetFileName(_yamlPath);

        _watcher = new FileSystemWatcher(dir, file)
        {
            NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.FileName | NotifyFilters.CreationTime,
            EnableRaisingEvents = true
        };
        _watcher.Changed += OnFileEvent;
        _watcher.Created += OnFileEvent;
        _watcher.Renamed += OnFileEvent;
    }

    private void OnFileEvent(object sender, FileSystemEventArgs e)
    {
        CancellationToken token;
        lock (_sync)
        {
            if (_disposed)
            {
                return;
            }

            _debounceCts?.Cancel();
            _debounceCts?.Dispose();
            _debounceCts = new CancellationTokenSource();
            token = _debounceCts.Token;
        }

        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(_debounce, token);
                TryReload();
            }
            catch (OperationCanceledException)
            {
                // Debounced by a newer write.
            }
        }, CancellationToken.None);
    }

    public bool TryReload()
    {
        ConfigLoadResult result;
        try
        {
            result = _loader.LoadFromFile(_yamlPath);
        }
        catch (IOException ex)
        {
            _logger.LogWarning(ex, "Transient IO error reading '{Path}' during hot reload; keeping previous config.", _yamlPath);
            return false;
        }

        if (!result.IsValid || result.Config is null)
        {
            if (_logger.IsEnabled(LogLevel.Error))
            {
                _logger.LogError(
                    "Hot reload rejected for '{Path}' ({Count} errors); keeping last known good configuration: {Errors}",
                    _yamlPath,
                    result.Errors.Count,
                    string.Join("; ", result.Errors));
            }

            ConfigReloadRejected?.Invoke(result.Errors);
            return false;
        }

        lock (_sync)
        {
            _currentConfig = result.Config;
        }

        _logger.LogInformation(
            "Hot reload succeeded for '{Path}': {SourceCount} sources, {TagCount} tags.",
            _yamlPath,
            result.Config.Sources.Count,
            result.Config.Tags.Count);
        ConfigReloaded?.Invoke(result.Config);
        return true;
    }

    public void Dispose()
    {
        lock (_sync)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _debounceCts?.Cancel();
            _debounceCts?.Dispose();
        }

        _watcher.EnableRaisingEvents = false;
        _watcher.Dispose();
    }
}
