using G3.Core.Models;
using G3.Historian.Oee;

namespace G3.Historian.Storage;

public sealed record CompressionReport(
    long SampleCount,
    long RawBytes,
    long CompressedBytes,
    double CompressionRatio);

public interface IHistorianRepository : IAsyncDisposable
{
    Task InitializeAsync(CancellationToken cancellationToken = default);
    Task<int> WriteSamplesAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken = default);
    Task WriteStateEventsAsync(IReadOnlyList<MachineStateEvent> events, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<MachineStateEvent>> QueryStateEventsAsync(
        string machineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default);
    Task<ProductionDelta> QueryProductionDeltaAsync(
        string machineId,
        string goodPartsTagPath,
        string scrapPartsTagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AggregatedSampleBucket>> QueryAggregatedSamplesAsync(
        string tagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyDictionary<string, IReadOnlyList<AggregatedSampleBucket>>> QueryManyTagsAggregatedAsync(
        IReadOnlyList<string> tagPaths,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default);
}
