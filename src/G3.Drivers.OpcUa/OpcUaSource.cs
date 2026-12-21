using System.Net;
using System.Threading.Channels;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using Microsoft.Extensions.Logging;
using Opc.Ua;
using Opc.Ua.Client;
using Opc.Ua.Configuration;

namespace G3.Drivers.OpcUa;

/// <summary>
/// Read-only subscription-based OPC UA ITagSource built on OPC Foundation UA-.NETStandard (ADR-302 / ADR-303).
/// Uses MonitoredItems with deadband filters (never polling), preserves SourceTimestamp vs ServerTimestamp
/// and StatusCode quality, and automatically recreates the Session + Subscription on server restarts.
/// </summary>
public sealed class OpcUaSource : ITagSource
{
    private readonly SourceConfig _config;
    private readonly IReadOnlyList<TagDefinition> _tags;
    private readonly ILogger<OpcUaSource> _logger;
    private readonly string _pkiRoot;
    private readonly bool _ownsPkiRoot;

    private volatile bool _isConnected;
    private long _reconnectCount;
    private long _samplesProduced;
    private long _badSamplesProduced;
    private DateTimeOffset? _lastSampleUtc;
    private string? _lastError;

    public string Name => _config.Name;
    public string Protocol => "opcua";

    public OpcUaSource(
        SourceConfig config,
        IReadOnlyList<TagDefinition> tags,
        ILogger<OpcUaSource> logger,
        string? pkiRoot = null)
    {
        _config = config;
        _tags = tags;
        _logger = logger;
        if (pkiRoot is null)
        {
            _pkiRoot = Path.Combine(Path.GetTempPath(), "g3-opcua-client-pki", Guid.NewGuid().ToString("N"));
            _ownsPkiRoot = true;
        }
        else
        {
            _pkiRoot = pkiRoot;
            _ownsPkiRoot = false;
        }
    }

    public SourceHealth GetHealth() =>
        new(
            Name,
            Protocol,
            _isConnected,
            Interlocked.Read(ref _reconnectCount),
            Interlocked.Read(ref _samplesProduced),
            Interlocked.Read(ref _badSamplesProduced),
            _lastSampleUtc,
            _lastError);

    public async Task RunAsync(ChannelWriter<Sample> writer, CancellationToken cancellationToken)
    {
        var endpointUrl = _config.Endpoint
            ?? throw new InvalidOperationException($"OPC UA source '{Name}' requires an endpoint.");

        var telemetry = DefaultTelemetry.Create(_ => { });
        var appConfig = await BuildAndValidateClientConfigAsync(telemetry, cancellationToken);
        var sessionFactory = new DefaultSessionFactory(telemetry);
        var hasConnectedOnce = false;
        var reconnectDelay = TimeSpan.FromMilliseconds(Math.Max(200, _config.ReconnectDelayMs));

        while (!cancellationToken.IsCancellationRequested)
        {
            ISession? session = null;
            using var sessionFaultCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

            try
            {
                var useSecurity = !string.Equals(_config.SecurityPolicy, "None", StringComparison.OrdinalIgnoreCase);
                var selectedEndpoint = await CoreClientUtils.SelectEndpointAsync(
                    appConfig,
                    endpointUrl,
                    useSecurity,
                    discoverTimeout: Math.Min(_config.TimeoutMs, 5000),
                    telemetry: telemetry,
                    ct: cancellationToken);

                var endpointConfig = EndpointConfiguration.Create(appConfig);
                var configuredEndpoint = new ConfiguredEndpoint(null, selectedEndpoint, endpointConfig);

                session = await sessionFactory.CreateAsync(
                    appConfig,
                    configuredEndpoint,
                    updateBeforeConnect: false,
                    sessionName: $"G3.Gateway.{Name}",
                    sessionTimeout: (uint)Math.Max(10_000, _config.TimeoutMs * 2),
                    identity: new UserIdentity(new AnonymousIdentityToken()),
                    preferredLocales: null,
                    ct: cancellationToken);

                session.KeepAliveInterval = 1000;
                session.KeepAlive += (_, e) =>
                {
                    if (ServiceResult.IsBad(e.Status))
                    {
                        _lastError = $"OPC UA KeepAlive bad status: {e.Status}";
                        _logger.LogWarning("OPC UA source '{Source}' detected KeepAlive failure ({Status}); triggering session recreation.",
                            Name, e.Status);
                        try
                        {
                            sessionFaultCts.Cancel();
                        }
                        catch (ObjectDisposedException)
                        {
                            // Already tearing down.
                        }
                    }
                };

                var minSampling = _tags.Count > 0 ? _tags.Min(t => t.SamplingMs) : _config.DefaultSamplingMs;
                var publishingInterval = Math.Clamp(minSampling / 2, 50, 1000);

                var subscription = new Subscription(session.DefaultSubscription)
                {
                    DisplayName = $"G3.Sub.{Name}",
                    PublishingEnabled = true,
                    PublishingInterval = publishingInterval,
                    KeepAliveCount = 5,
                    LifetimeCount = 30,
                    MaxNotificationsPerPublish = 1000
                };

                foreach (var tag in _tags)
                {
                    var item = new MonitoredItem(subscription.DefaultItem)
                    {
                        DisplayName = tag.Path,
                        StartNodeId = NodeId.Parse(tag.Address),
                        AttributeId = Attributes.Value,
                        MonitoringMode = MonitoringMode.Reporting,
                        SamplingInterval = Math.Max(50, tag.SamplingMs),
                        QueueSize = 10,
                        DiscardOldest = true
                    };

                    if (tag.Deadband > 0 && IsNumericType(tag.DataType))
                    {
                        item.Filter = new DataChangeFilter
                        {
                            Trigger = DataChangeTrigger.StatusValue,
                            DeadbandType = (uint)DeadbandType.Absolute,
                            DeadbandValue = tag.Deadband
                        };
                    }

                    var capturedTag = tag;
                    item.Notification += (monitoredItem, _) =>
                    {
                        foreach (var dv in monitoredItem.DequeueValues())
                        {
                            EmitDataValue(capturedTag, dv, writer);
                        }
                    };

                    subscription.AddItem(item);
                }

                session.AddSubscription(subscription);
                await subscription.CreateAsync(cancellationToken);

                _isConnected = true;
                _lastError = null;

                if (hasConnectedOnce)
                {
                    Interlocked.Increment(ref _reconnectCount);
                    _logger.LogInformation(
                        "OPC UA source '{Source}' reconnected to {Endpoint} and recreated subscription ({TagCount} MonitoredItems).",
                        Name, endpointUrl, _tags.Count);
                }
                else
                {
                    hasConnectedOnce = true;
                    _logger.LogInformation(
                        "OPC UA source '{Source}' connected to {Endpoint} with {TagCount} MonitoredItems (publishing={Interval}ms).",
                        Name, endpointUrl, _tags.Count, publishingInterval);
                }

                // Wait until cancellation or keep-alive failure triggers session recreation.
                await Task.Delay(Timeout.InfiniteTimeSpan, sessionFaultCts.Token);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (OperationCanceledException) when (sessionFaultCts.IsCancellationRequested)
            {
                // KeepAlive detected server loss; fall through to cleanup + reconnect.
                _isConnected = false;
                await EmitBadQualityAsync(writer, cancellationToken);
            }
            catch (Exception ex)
            {
                _isConnected = false;
                _lastError = ex.Message;
                _logger.LogWarning(ex, "OPC UA source '{Source}' connection/subscription error ({Endpoint}); retrying in {DelayMs} ms.",
                    Name, endpointUrl, reconnectDelay.TotalMilliseconds);
                await EmitBadQualityAsync(writer, cancellationToken);
            }
            finally
            {
                _isConnected = false;
                if (session is not null)
                {
                    try
                    {
                        await session.CloseAsync(closeChannel: true, ct: CancellationToken.None);
                    }
                    catch
                    {
                        // Ignore errors closing dead session.
                    }

                    session.Dispose();
                }
            }

            if (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(reconnectDelay, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private void EmitDataValue(TagDefinition tag, DataValue dv, ChannelWriter<Sample> writer)
    {
        var gatewayUtc = DateTimeOffset.UtcNow;
        var sourceTs = dv.SourceTimestamp != DateTime.MinValue
            ? new DateTimeOffset(DateTime.SpecifyKind(dv.SourceTimestamp, DateTimeKind.Utc))
            : gatewayUtc;
        var serverTs = dv.ServerTimestamp != DateTime.MinValue
            ? new DateTimeOffset(DateTime.SpecifyKind(dv.ServerTimestamp, DateTimeKind.Utc))
            : gatewayUtc;

        var quality = MapStatusCode(dv.StatusCode);
        var sample = new Sample
        {
            TagPath = tag.Path,
            Value = quality == SampleQuality.Bad ? null : dv.Value,
            Quality = quality,
            SourceTimestamp = sourceTs,
            ServerTimestamp = serverTs,
            Unit = tag.Unit,
            G1AssetCode = tag.G1AssetCode
        };

        if (writer.TryWrite(sample))
        {
            Interlocked.Increment(ref _samplesProduced);
            if (quality == SampleQuality.Bad)
            {
                Interlocked.Increment(ref _badSamplesProduced);
            }

            _lastSampleUtc = gatewayUtc;
        }
    }

    private async Task EmitBadQualityAsync(ChannelWriter<Sample> writer, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        foreach (var tag in _tags)
        {
            if (ct.IsCancellationRequested)
            {
                break;
            }

            var bad = new Sample
            {
                TagPath = tag.Path,
                Value = null,
                Quality = SampleQuality.Bad,
                SourceTimestamp = now,
                ServerTimestamp = now,
                Unit = tag.Unit,
                G1AssetCode = tag.G1AssetCode
            };

            await writer.WriteAsync(bad, ct);
            Interlocked.Increment(ref _badSamplesProduced);
        }
    }

    public static SampleQuality MapStatusCode(StatusCode statusCode)
    {
        if (StatusCode.IsGood(statusCode))
        {
            return SampleQuality.Good;
        }

        if (StatusCode.IsUncertain(statusCode))
        {
            return SampleQuality.Uncertain;
        }

        return SampleQuality.Bad;
    }

    private static bool IsNumericType(TagDataType type) =>
        type is TagDataType.Float64 or TagDataType.Float32
            or TagDataType.Int16 or TagDataType.UInt16
            or TagDataType.Int32 or TagDataType.UInt32;

    private async Task<ApplicationConfiguration> BuildAndValidateClientConfigAsync(
        ITelemetryContext telemetry,
        CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(_pkiRoot);
        var allowUntrusted = string.Equals(_config.SecurityPolicy, "None", StringComparison.OrdinalIgnoreCase);

        var config = new ApplicationConfiguration(telemetry)
        {
            ApplicationName = $"G3.Gateway.{Name}",
            ApplicationUri = $"urn:{Dns.GetHostName()}:G3:Gateway:{Name}",
            ProductUri = "urn:g3:edge-gateway",
            ApplicationType = ApplicationType.Client,
            SecurityConfiguration = new SecurityConfiguration
            {
                ApplicationCertificate = new CertificateIdentifier
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(_pkiRoot, "own"),
                    SubjectName = $"CN=G3.Gateway.{Name}, O=G3"
                },
                TrustedIssuerCertificates = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(_pkiRoot, "issuers")
                },
                TrustedPeerCertificates = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(_pkiRoot, "trusted")
                },
                RejectedCertificateStore = new CertificateTrustList
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(_pkiRoot, "rejected")
                },
                AutoAcceptUntrustedCertificates = allowUntrusted,
                AddAppCertToTrustedStore = true
            },
            TransportConfigurations = [],
            TransportQuotas = new TransportQuotas { OperationTimeout = Math.Max(5000, _config.TimeoutMs) },
            ClientConfiguration = new ClientConfiguration { DefaultSessionTimeout = 15_000 },
            DisableHiResClock = false
        };

        await config.ValidateAsync(ApplicationType.Client, cancellationToken);

        if (allowUntrusted)
        {
            config.CertificateValidator.CertificateValidation += (_, e) => e.Accept = true;
        }

        var app = new ApplicationInstance(config, telemetry)
        {
            ApplicationName = config.ApplicationName,
            ApplicationType = ApplicationType.Client
        };

        await app.CheckApplicationInstanceCertificatesAsync(silent: true, lifeTimeInMonths: 12, ct: cancellationToken);
        return config;
    }

    public ValueTask DisposeAsync()
    {
        _isConnected = false;
        if (_ownsPkiRoot)
        {
            try
            {
                if (Directory.Exists(_pkiRoot))
                {
                    Directory.Delete(_pkiRoot, recursive: true);
                }
            }
            catch
            {
                // Best-effort temp cert cleanup.
            }
        }

        return ValueTask.CompletedTask;
    }
}
