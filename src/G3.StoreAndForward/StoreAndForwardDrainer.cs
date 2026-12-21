using System.Diagnostics;
using G3.Core.Abstractions;
using G3.Core.Configuration;
using Microsoft.Extensions.Logging;

namespace G3.StoreAndForward;

/// <summary>
/// Drains persisted historical samples from <see cref="SqliteSampleStore"/> in strict FIFO order per tag
/// with `IsHistorical = true` and configurable rate limiting so reconnecting never floods the broker (ADR-308).
/// </summary>
public sealed class StoreAndForwardDrainer
{
    private readonly SqliteSampleStore _store;
    private readonly StoreAndForwardConfig _config;
    private readonly ILogger<StoreAndForwardDrainer> _logger;

    public StoreAndForwardDrainer(
        SqliteSampleStore store,
        StoreAndForwardConfig config,
        ILogger<StoreAndForwardDrainer> logger)
    {
        _store = store;
        _config = config;
        _logger = logger;
    }

    /// <summary>
    /// Drains one rate-limited batch if the publisher is ready. Returns the number of samples drained.
    /// </summary>
    public async Task<int> DrainOnceAsync(IMqttPublisher publisher, CancellationToken cancellationToken)
    {
        if (!publisher.IsReadyToPublish || _store.QueuedCount == 0)
        {
            return 0;
        }

        var batchSize = Math.Clamp(_config.DrainBatchSize, 1, 2000);
        var rows = await _store.PeekBatchAsync(batchSize, cancellationToken);
        if (rows.Count == 0)
        {
            return 0;
        }

        var sw = Stopwatch.StartNew();
        var samples = rows.Select(r => r.Sample).ToList();
        await publisher.PublishBatchAsync(samples, cancellationToken);
        await _store.AcknowledgeDrainedAsync(rows, cancellationToken);
        sw.Stop();

        // Enforce rate limiting (MaxDrainSamplesPerSecond) so broker is never overwhelmed
        if (_config.MaxDrainSamplesPerSecond > 0)
        {
            var minDurationMs = (rows.Count * 1000.0) / _config.MaxDrainSamplesPerSecond;
            var remainingMs = minDurationMs - sw.Elapsed.TotalMilliseconds;
            if (remainingMs >= 2.0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(remainingMs), cancellationToken);
            }
        }

        if (_store.QueuedCount == 0)
        {
            _logger.LogInformation("Store-and-forward queue completely drained (totalDrained={Total}).",
                _store.GetMetrics().DrainedTotal);
        }

        return rows.Count;
    }
}
