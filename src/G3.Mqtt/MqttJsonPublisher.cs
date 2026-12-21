using System.Text.Json;
using System.Text.Json.Serialization;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using G3.Core.Models;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace G3.Mqtt;

/// <summary>
/// F1 MQTT JSON publisher (precursor to F2 Sparkplug B UNS).
/// Publishes Samples to `{topicPrefix}/{tagPath}` preserving quality, timestamps, and sequence.
/// </summary>
public sealed class MqttJsonPublisher : IMqttPublisher
{
    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    private readonly MqttConfig _config;
    private readonly ILogger<MqttJsonPublisher> _logger;
    private readonly IMqttClient _client;
    private readonly MqttClientOptions _clientOptions;
    private readonly SemaphoreSlim _connectLock = new(1, 1);
    private long _publishedCount;

    public bool IsConnected => _client.IsConnected;
    public long PublishedCount => Interlocked.Read(ref _publishedCount);

    public MqttJsonPublisher(MqttConfig config, ILogger<MqttJsonPublisher> logger)
    {
        _config = config;
        _logger = logger;
        _client = new MqttClientFactory().CreateMqttClient();
        _clientOptions = new MqttClientOptionsBuilder()
            .WithTcpServer(config.Host, config.Port)
            .WithClientId(config.ClientId)
            .WithCleanSession()
            .Build();
    }

    public async Task ConnectAsync(CancellationToken cancellationToken)
    {
        if (_client.IsConnected)
        {
            return;
        }

        await _connectLock.WaitAsync(cancellationToken);
        try
        {
            if (_client.IsConnected)
            {
                return;
            }

            await _client.ConnectAsync(_clientOptions, cancellationToken);
            _logger.LogInformation("Connected to MQTT broker at {Host}:{Port} as '{ClientId}'.",
                _config.Host, _config.Port, _config.ClientId);
        }
        finally
        {
            _connectLock.Release();
        }
    }

    public async Task PublishAsync(Sample sample, CancellationToken cancellationToken)
    {
        if (!_client.IsConnected)
        {
            await ConnectAsync(cancellationToken);
        }

        var topic = BuildTopic(_config.TopicPrefix, sample.TagPath);
        var payload = JsonSerializer.SerializeToUtf8Bytes(sample, SerializerOptions);
        var qos = _config.QualityOfService == 1
            ? MqttQualityOfServiceLevel.AtLeastOnce
            : MqttQualityOfServiceLevel.AtMostOnce;

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(qos)
            .Build();

        await _client.PublishAsync(message, cancellationToken);
        Interlocked.Increment(ref _publishedCount);
    }

    public static string BuildTopic(string? prefix, string tagPath)
    {
        var cleanPath = tagPath.Trim('/');
        if (string.IsNullOrWhiteSpace(prefix))
        {
            return cleanPath;
        }

        return $"{prefix.Trim('/')}/{cleanPath}";
    }

    public async ValueTask DisposeAsync()
    {
        if (_client.IsConnected)
        {
            try
            {
                await _client.DisconnectAsync();
            }
            catch
            {
                // Ignore disconnect errors during teardown.
            }
        }

        _client.Dispose();
        _connectLock.Dispose();
    }
}
