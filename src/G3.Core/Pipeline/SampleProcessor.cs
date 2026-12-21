using System.Collections.Concurrent;
using System.Globalization;
using G3.Core.Models;

namespace G3.Core.Pipeline;

/// <summary>
/// Applies engineering-unit scaling, deadband filtering, metadata enrichment,
/// and per-tag monotonic sequence numbering while strictly preserving Quality
/// and distinct SourceTimestamp / ServerTimestamp values.
/// </summary>
public sealed class SampleProcessor
{
    private sealed class TagRuntimeState
    {
        public readonly object SyncRoot = new();
        public TagDefinition Definition;
        public bool HasLastEmitted;
        public object? LastEmittedValue;
        public SampleQuality LastEmittedQuality;
        public long Sequence;

        public TagRuntimeState(TagDefinition definition)
        {
            Definition = definition;
        }
    }

    private readonly ConcurrentDictionary<string, TagRuntimeState> _states = new(StringComparer.Ordinal);

    public SampleProcessor(IEnumerable<TagDefinition> tags)
    {
        UpdateTags(tags);
    }

    public void UpdateTags(IEnumerable<TagDefinition> tags)
    {
        var incoming = tags.ToDictionary(t => t.Path, StringComparer.Ordinal);

        foreach (var existingKey in _states.Keys)
        {
            if (!incoming.ContainsKey(existingKey))
            {
                _states.TryRemove(existingKey, out _);
            }
        }

        foreach (var (path, definition) in incoming)
        {
            _states.AddOrUpdate(
                path,
                _ => new TagRuntimeState(definition),
                (_, state) =>
                {
                    lock (state.SyncRoot)
                    {
                        state.Definition = definition;
                    }

                    return state;
                });
        }
    }

    /// <summary>
    /// Processes a raw sample. Returns the enriched/scaled sample if it passes deadband filtering,
    /// or null if suppressed by deadband.
    /// </summary>
    public Sample? Process(Sample rawSample)
    {
        if (!_states.TryGetValue(rawSample.TagPath, out var state))
        {
            return rawSample with { Seq = Math.Max(1, rawSample.Seq) };
        }

        lock (state.SyncRoot)
        {
            var def = state.Definition;
            var transformedValue = ApplyScalingIfApplicable(rawSample.Value, rawSample.Quality, def);

            if (ShouldSuppressByDeadband(state, transformedValue, rawSample.Quality, def.Deadband))
            {
                return null;
            }

            state.Sequence++;
            state.HasLastEmitted = true;
            state.LastEmittedValue = transformedValue;
            state.LastEmittedQuality = rawSample.Quality;

            var effectivePriority = rawSample.Quality == SampleQuality.Bad
                ? SamplePriority.Alarm
                : (rawSample.Priority > def.Priority ? rawSample.Priority : def.Priority);

            return rawSample with
            {
                Value = transformedValue,
                Seq = state.Sequence,
                Unit = string.IsNullOrEmpty(def.Unit) ? rawSample.Unit : def.Unit,
                G1AssetCode = def.G1AssetCode ?? rawSample.G1AssetCode,
                Priority = effectivePriority
            };
        }
    }

    private static object? ApplyScalingIfApplicable(object? value, SampleQuality quality, TagDefinition def)
    {
        if (value is null || quality == SampleQuality.Bad || def.Scale is null)
        {
            return value;
        }

        if (TryToDouble(value, out var numeric))
        {
            return def.Scale.Apply(numeric);
        }

        return value;
    }

    private static bool ShouldSuppressByDeadband(
        TagRuntimeState state,
        object? currentValue,
        SampleQuality currentQuality,
        double deadband)
    {
        if (!state.HasLastEmitted)
        {
            return false;
        }

        // Always report quality transitions (e.g. Good -> Bad or Bad -> Good).
        if (state.LastEmittedQuality != currentQuality)
        {
            return false;
        }

        if (deadband <= 0)
        {
            return false;
        }

        if (TryToDouble(state.LastEmittedValue, out var prevNumeric) &&
            TryToDouble(currentValue, out var currNumeric))
        {
            return Math.Abs(currNumeric - prevNumeric) < deadband;
        }

        return Equals(state.LastEmittedValue, currentValue);
    }

    private static bool TryToDouble(object? value, out double result)
    {
        switch (value)
        {
            case double d:
                result = d;
                return true;
            case float f:
                result = f;
                return true;
            case int i:
                result = i;
                return true;
            case uint u:
                result = u;
                return true;
            case short s:
                result = s;
                return true;
            case ushort us:
                result = us;
                return true;
            case long l:
                result = l;
                return true;
            case ulong ul:
                result = ul;
                return true;
            case byte b:
                result = b;
                return true;
            case sbyte sb:
                result = sb;
                return true;
            case decimal dec:
                result = (double)dec;
                return true;
            case string str when double.TryParse(str, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed):
                result = parsed;
                return true;
            default:
                result = 0;
                return false;
        }
    }
}
