using System.Collections.Concurrent;
using G3.Core.Models;

namespace G3.Core.Pipeline;

public readonly record struct SampleDedupKey(string TagPath, long SourceTimestampMs, long Seq);

/// <summary>
/// Deterministic deduplicator for QoS 1 MQTT / Store-and-Forward redeliveries
/// keyed by (tagPath, sourceTimestampMs, seq) per ADR-307 / ADR-308.
/// </summary>
public sealed class SampleDeduplicator
{
    private readonly ConcurrentDictionary<SampleDedupKey, byte> _seen = new();
    private long _duplicateCount;

    public long DuplicateCount => Interlocked.Read(ref _duplicateCount);
    public int UniqueCount => _seen.Count;

    public bool TryAccept(Sample sample) =>
        TryAccept(new SampleDedupKey(sample.TagPath, sample.SourceTimestamp.ToUnixTimeMilliseconds(), sample.Seq));

    public bool TryAccept(SampleDedupKey key)
    {
        if (_seen.TryAdd(key, 0))
        {
            return true;
        }

        Interlocked.Increment(ref _duplicateCount);
        return false;
    }
}
