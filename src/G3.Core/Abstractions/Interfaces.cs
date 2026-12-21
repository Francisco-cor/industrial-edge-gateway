using System.Threading.Channels;
using G3.Core.Models;

namespace G3.Core.Abstractions;

public sealed record SourceHealth(
    string SourceName,
    string Protocol,
    bool IsConnected,
    long ReconnectCount,
    long SamplesProduced,
    long BadSamplesProduced,
    DateTimeOffset? LastSampleUtc,
    string? LastError);

public interface ITagSource : IAsyncDisposable
{
    string Name { get; }
    string Protocol { get; }
    SourceHealth GetHealth();
    Task RunAsync(ChannelWriter<Sample> writer, CancellationToken cancellationToken);
}

public interface IMqttPublisher : IAsyncDisposable
{
    bool IsConnected { get; }
    bool IsReadyToPublish => IsConnected;
    long PublishedCount { get; }
    Task ConnectAsync(CancellationToken cancellationToken);
    Task PublishAsync(Sample sample, CancellationToken cancellationToken);
    async Task PublishBatchAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken)
    {
        foreach (var sample in samples)
        {
            await PublishAsync(sample, cancellationToken);
        }
    }
    Task UpdateCatalogAsync(IReadOnlyList<TagDefinition> tags, CancellationToken cancellationToken) => Task.CompletedTask;
    Task PublishGatewayDiagnosticAsync(string metricName, long value, CancellationToken cancellationToken) => Task.CompletedTask;
}
