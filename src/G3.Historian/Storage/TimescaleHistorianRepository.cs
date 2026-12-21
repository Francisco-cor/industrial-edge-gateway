using System.Globalization;
using G3.Core.Models;
using G3.Historian.Oee;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace G3.Historian.Storage;

/// <summary>
/// Production TimescaleDB historian repository (ADR-309) backed by Npgsql:
/// - Writes idempotently into `samples` hypertable (ON CONFLICT (tag_path, source_ts, seq) DO NOTHING).
/// - Queries `samples_1m` continuous aggregate for sub-second 1-day x 500-tag analytics.
/// - Refreshes affected continuous aggregate ranges when late `is_historical = true` store-and-forward
///   batches arrive.
/// </summary>
public sealed class TimescaleHistorianRepository : IHistorianRepository
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<TimescaleHistorianRepository> _logger;

    public TimescaleHistorianRepository(string connectionString, ILogger<TimescaleHistorianRepository> logger)
    {
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _logger = logger;
    }

    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT extname FROM pg_extension WHERE extname = 'timescaledb';";
        var ext = await cmd.ExecuteScalarAsync(cancellationToken);
        _logger.LogInformation("Connected to PostgreSQL historian (timescaledb extension={Present}).", ext is not null);
    }

    public async Task<int> WriteSamplesAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken = default)
    {
        if (samples.Count == 0)
        {
            return 0;
        }

        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);

        var inserted = 0;
        DateTimeOffset? minHistoricalTs = null;
        DateTimeOffset? maxHistoricalTs = null;

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO samples (tag_path, source_ts, server_ts, seq, value_num, value_text, quality, unit, g1_asset_code, is_historical)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (tag_path, source_ts, seq) DO NOTHING;
            """;

        var pTag = new NpgsqlParameter<string>();
        var pSts = new NpgsqlParameter<DateTimeOffset>();
        var pSrv = new NpgsqlParameter<DateTimeOffset>();
        var pSeq = new NpgsqlParameter<long>();
        var pVnum = new NpgsqlParameter<double?>();
        var pVtxt = new NpgsqlParameter<string?>();
        var pQual = new NpgsqlParameter<short>();
        var pUnit = new NpgsqlParameter<string?>();
        var pAsset = new NpgsqlParameter<string?>();
        var pHist = new NpgsqlParameter<bool>();
        cmd.Parameters.AddRange(new NpgsqlParameter[] { pTag, pSts, pSrv, pSeq, pVnum, pVtxt, pQual, pUnit, pAsset, pHist });
        await cmd.PrepareAsync(cancellationToken);

        foreach (var s in samples)
        {
            var hasNum = TryToDouble(s.Value, out var numVal);
            pTag.TypedValue = s.TagPath;
            pSts.TypedValue = s.SourceTimestamp;
            pSrv.TypedValue = s.ServerTimestamp;
            pSeq.TypedValue = s.Seq;
            pVnum.TypedValue = hasNum ? numVal : null;
            pVtxt.TypedValue = !hasNum && s.Value is not null ? Convert.ToString(s.Value, CultureInfo.InvariantCulture) : null;
            pQual.TypedValue = (short)s.Quality;
            pUnit.TypedValue = s.Unit;
            pAsset.TypedValue = s.G1AssetCode;
            pHist.TypedValue = s.IsHistorical;

            inserted += await cmd.ExecuteNonQueryAsync(cancellationToken);

            if (s.IsHistorical)
            {
                minHistoricalTs = minHistoricalTs is null || s.SourceTimestamp < minHistoricalTs ? s.SourceTimestamp : minHistoricalTs;
                maxHistoricalTs = maxHistoricalTs is null || s.SourceTimestamp > maxHistoricalTs ? s.SourceTimestamp : maxHistoricalTs;
            }
        }

        await tx.CommitAsync(cancellationToken);

        // Trigger continuous aggregate refresh for late store-and-forward arrivals
        if (minHistoricalTs is not null && maxHistoricalTs is not null)
        {
            try
            {
                await using var refresh = conn.CreateCommand();
                refresh.CommandText = "CALL refresh_continuous_aggregate('samples_1m', $1, $2);";
                refresh.Parameters.AddWithValue(minHistoricalTs.Value.AddMinutes(-1));
                refresh.Parameters.AddWithValue(maxHistoricalTs.Value.AddMinutes(2));
                await refresh.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (PostgresException ex)
            {
                _logger.LogDebug(ex, "Continuous aggregate refresh skipped (scheduled background policy will catch up).");
            }
        }

        return inserted;
    }

    public async Task WriteStateEventsAsync(IReadOnlyList<MachineStateEvent> events, CancellationToken cancellationToken = default)
    {
        if (events.Count == 0)
        {
            return;
        }

        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO machine_state_events (machine_id, line_id, event_ts, state, reason)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (machine_id, event_ts) DO UPDATE SET state = EXCLUDED.state, reason = EXCLUDED.reason;
            """;

        var pMid = new NpgsqlParameter<string>();
        var pLid = new NpgsqlParameter<string>();
        var pTs = new NpgsqlParameter<DateTimeOffset>();
        var pSt = new NpgsqlParameter<short>();
        var pReason = new NpgsqlParameter<string?>();
        cmd.Parameters.AddRange(new NpgsqlParameter[] { pMid, pLid, pTs, pSt, pReason });
        await cmd.PrepareAsync(cancellationToken);

        foreach (var ev in events)
        {
            pMid.TypedValue = ev.MachineId;
            pLid.TypedValue = ev.LineId;
            pTs.TypedValue = ev.TimestampUtc;
            pSt.TypedValue = (short)ev.RawState;
            pReason.TypedValue = ev.Reason;
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<MachineStateEvent>> QueryStateEventsAsync(
        string machineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        var list = new List<MachineStateEvent>();

        await using (var prevCmd = conn.CreateCommand())
        {
            prevCmd.CommandText = """
                SELECT machine_id, line_id, event_ts, state, reason
                FROM machine_state_events
                WHERE machine_id = $1 AND event_ts <= $2
                ORDER BY event_ts DESC
                LIMIT 1;
                """;
            prevCmd.Parameters.AddWithValue(machineId);
            prevCmd.Parameters.AddWithValue(fromUtc);
            await using var r = await prevCmd.ExecuteReaderAsync(cancellationToken);
            if (await r.ReadAsync(cancellationToken))
            {
                list.Add(new MachineStateEvent(r.GetString(0), r.GetString(1), (OeeMachineState)r.GetInt16(3), r.GetFieldValue<DateTimeOffset>(2), r.IsDBNull(4) ? null : r.GetString(4)));
            }
        }

        await using (var rangeCmd = conn.CreateCommand())
        {
            rangeCmd.CommandText = """
                SELECT machine_id, line_id, event_ts, state, reason
                FROM machine_state_events
                WHERE machine_id = $1 AND event_ts > $2 AND event_ts <= $3
                ORDER BY event_ts ASC;
                """;
            rangeCmd.Parameters.AddWithValue(machineId);
            rangeCmd.Parameters.AddWithValue(fromUtc);
            rangeCmd.Parameters.AddWithValue(toUtc);
            await using var r = await rangeCmd.ExecuteReaderAsync(cancellationToken);
            while (await r.ReadAsync(cancellationToken))
            {
                list.Add(new MachineStateEvent(r.GetString(0), r.GetString(1), (OeeMachineState)r.GetInt16(3), r.GetFieldValue<DateTimeOffset>(2), r.IsDBNull(4) ? null : r.GetString(4)));
            }
        }

        return list;
    }

    public async Task<ProductionDelta> QueryProductionDeltaAsync(
        string machineId,
        string goodPartsTagPath,
        string scrapPartsTagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        var good = await QueryCounterDeltaAsync(conn, goodPartsTagPath, fromUtc, toUtc, cancellationToken);
        var scrap = await QueryCounterDeltaAsync(conn, scrapPartsTagPath, fromUtc, toUtc, cancellationToken);
        return new ProductionDelta(machineId, fromUtc, toUtc, good, scrap);
    }

    public async Task<IReadOnlyList<AggregatedSampleBucket>> QueryAggregatedSamplesAsync(
        string tagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default)
    {
        var map = await QueryManyTagsAggregatedAsync([tagPath], fromUtc, toUtc, agg, bucket, cancellationToken);
        return map.TryGetValue(tagPath, out var list) ? list : [];
    }

    public async Task<IReadOnlyDictionary<string, IReadOnlyList<AggregatedSampleBucket>>> QueryManyTagsAggregatedAsync(
        IReadOnlyList<string> tagPaths,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        var useCagg = bucket >= TimeSpan.FromMinutes(1);

        cmd.CommandText = useCagg
            ? """
              SELECT tag_path,
                     time_bucket($1::interval, bucket) AS tb,
                     SUM(avg_val * sample_count) / NULLIF(SUM(sample_count), 0) AS avg_v,
                     MIN(min_val) AS min_v,
                     MAX(max_val) AS max_v,
                     last(last_val, bucket) AS last_v,
                     SUM(sample_count) AS cnt
              FROM samples_1m
              WHERE tag_path = ANY($2) AND bucket >= $3 AND bucket < $4
              GROUP BY tag_path, tb
              ORDER BY tag_path, tb ASC;
              """
            : """
              SELECT tag_path,
                     time_bucket($1::interval, source_ts) AS tb,
                     AVG(value_num) AS avg_v,
                     MIN(value_num) AS min_v,
                     MAX(value_num) AS max_v,
                     last(value_num, source_ts) AS last_v,
                     COUNT(*) AS cnt
              FROM samples
              WHERE tag_path = ANY($2) AND source_ts >= $3 AND source_ts < $4 AND value_num IS NOT NULL AND quality != 2
              GROUP BY tag_path, tb
              ORDER BY tag_path, tb ASC;
              """;

        cmd.Parameters.AddWithValue(bucket);
        cmd.Parameters.AddWithValue(tagPaths.ToArray());
        cmd.Parameters.AddWithValue(fromUtc);
        cmd.Parameters.AddWithValue(toUtc);

        var result = new Dictionary<string, List<AggregatedSampleBucket>>(StringComparer.Ordinal);
        await using var r = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await r.ReadAsync(cancellationToken))
        {
            var tag = r.GetString(0);
            var tb = r.GetFieldValue<DateTimeOffset>(1);
            var avg = r.GetDouble(2);
            var min = r.GetDouble(3);
            var max = r.GetDouble(4);
            var last = r.GetDouble(5);
            var cnt = r.GetInt64(6);
            var selected = agg switch
            {
                AggregateFunction.Min => min,
                AggregateFunction.Max => max,
                AggregateFunction.Last => last,
                _ => avg
            };

            if (!result.TryGetValue(tag, out var list))
            {
                list = [];
                result[tag] = list;
            }

            list.Add(new AggregatedSampleBucket(tb, selected, min, max, avg, last, cnt));
        }

        return result.ToDictionary(kv => kv.Key, kv => (IReadOnlyList<AggregatedSampleBucket>)kv.Value, StringComparer.Ordinal);
    }

    private static async Task<long> QueryCounterDeltaAsync(
        NpgsqlConnection conn,
        string tagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COALESCE(MAX(value_num) - MIN(value_num), 0)
            FROM samples
            WHERE tag_path = $1 AND source_ts >= $2 AND source_ts <= $3 AND value_num IS NOT NULL;
            """;
        cmd.Parameters.AddWithValue(tagPath);
        cmd.Parameters.AddWithValue(fromUtc);
        cmd.Parameters.AddWithValue(toUtc);
        var val = await cmd.ExecuteScalarAsync(ct);
        return val is null || val == DBNull.Value ? 0L : Math.Max(0L, (long)Math.Round(Convert.ToDouble(val, CultureInfo.InvariantCulture)));
    }

    private static bool TryToDouble(object? value, out double result)
    {
        switch (value)
        {
            case double d: result = d; return true;
            case float f: result = f; return true;
            case int i: result = i; return true;
            case long l: result = l; return true;
            case short s: result = s; return true;
            case ushort us: result = us; return true;
            case uint ui: result = ui; return true;
            case decimal dec: result = (double)dec; return true;
            default: result = 0; return false;
        }
    }

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();
}
