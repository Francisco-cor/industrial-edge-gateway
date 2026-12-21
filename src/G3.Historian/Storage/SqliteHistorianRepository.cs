using System.Globalization;
using System.Runtime.InteropServices;
using G3.Core.Models;
using G3.Historian.Oee;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace G3.Historian.Storage;

/// <summary>
/// Embedded SQLite WAL historian implementing <see cref="IHistorianRepository"/> with:
/// - Idempotent sample ingestion on (tag_path, source_ts_ms, seq).
/// - Integer tag dictionary (`tags`) + hourly-packed 1-minute continuous aggregate blocks (`samples_1m_blocks`,
///   60 fixed slots per tag-hour) enabling sub-100ms 1-day x 500-tag (720,000 bucket) queries.
/// - Exact incremental merge for late-arriving historical samples from F2 store-and-forward.
/// - Columnar chunk compression (`compressed_chunks`).
/// </summary>
public sealed class SqliteHistorianRepository : IHistorianRepository
{
    private const long OneMinuteMs = 60_000L;
    private const long OneHourMs = 3_600_000L;
    private const int MinutesPerHour = 60;

    [StructLayout(LayoutKind.Sequential, Pack = 8)]
    private struct MinuteSlot
    {
        public double Sum;
        public double Min;
        public double Max;
        public long LastTsMs;
        public double LastVal;
        public long Count;
    }

    private static readonly int BlockByteLength = MinutesPerHour * Marshal.SizeOf<MinuteSlot>();

    private readonly ILogger<SqliteHistorianRepository> _logger;
    private readonly SemaphoreSlim _dbLock = new(1, 1);
    private readonly SqliteConnection _connection;
    private readonly Dictionary<string, int> _tagIdByPath = new(StringComparer.Ordinal);
    private readonly Dictionary<int, string> _tagPathById = [];
    private bool _disposed;

    public string DatabasePath { get; }

    public SqliteHistorianRepository(string databasePath, ILogger<SqliteHistorianRepository> logger)
    {
        DatabasePath = Path.GetFullPath(databasePath);
        _logger = logger;

        var dir = Path.GetDirectoryName(DatabasePath);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        var cs = new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false
        }.ToString();

        _connection = new SqliteConnection(cs);
        _connection.Open();
    }

    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            using var cmd = _connection.CreateCommand();
            cmd.CommandText = """
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                PRAGMA temp_store = MEMORY;
                PRAGMA cache_size = -65536;
                PRAGMA mmap_size = 268435456;
                PRAGMA busy_timeout = 5000;

                CREATE TABLE IF NOT EXISTS tags (
                    tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tag_path TEXT NOT NULL UNIQUE
                );

                CREATE TABLE IF NOT EXISTS samples (
                    tag_path TEXT NOT NULL,
                    source_ts_ms INTEGER NOT NULL,
                    server_ts_ms INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    value_num REAL NULL,
                    value_text TEXT NULL,
                    quality INTEGER NOT NULL,
                    unit TEXT NULL,
                    g1_asset_code TEXT NULL,
                    is_historical INTEGER NOT NULL,
                    PRIMARY KEY (tag_path, source_ts_ms, seq)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS samples_1m_blocks (
                    hour_ms INTEGER NOT NULL,
                    tag_id INTEGER NOT NULL,
                    slots BLOB NOT NULL,
                    PRIMARY KEY (hour_ms, tag_id)
                ) WITHOUT ROWID;

                CREATE INDEX IF NOT EXISTS idx_samples_1m_blocks_tag ON samples_1m_blocks (tag_id, hour_ms);

                CREATE TABLE IF NOT EXISTS machine_state_events (
                    machine_id TEXT NOT NULL,
                    line_id TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    state INTEGER NOT NULL,
                    reason TEXT NULL,
                    PRIMARY KEY (machine_id, ts_ms)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS compressed_chunks (
                    tag_path TEXT NOT NULL,
                    chunk_start_ms INTEGER NOT NULL,
                    chunk_end_ms INTEGER NOT NULL,
                    sample_count INTEGER NOT NULL,
                    raw_bytes INTEGER NOT NULL,
                    compressed_bytes INTEGER NOT NULL,
                    payload BLOB NOT NULL,
                    PRIMARY KEY (tag_path, chunk_start_ms)
                ) WITHOUT ROWID;
                """;
            cmd.ExecuteNonQuery();

            LoadTagDictionaryLocked();
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<int> WriteSamplesAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken = default)
    {
        if (samples.Count == 0)
        {
            return 0;
        }

        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var inserted = 0;
            var dirtyBlocks = new Dictionary<(long HourMs, int TagId), byte[]>();

            using var tx = _connection.BeginTransaction();

            using var insertSample = _connection.CreateCommand();
            insertSample.Transaction = tx;
            insertSample.CommandText = """
                INSERT OR IGNORE INTO samples
                    (tag_path, source_ts_ms, server_ts_ms, seq, value_num, value_text, quality, unit, g1_asset_code, is_historical)
                VALUES
                    ($tag, $sts, $srvts, $seq, $vnum, $vtxt, $qual, $unit, $asset, $hist);
                """;
            var pTag = insertSample.Parameters.Add("$tag", SqliteType.Text);
            var pSts = insertSample.Parameters.Add("$sts", SqliteType.Integer);
            var pSrv = insertSample.Parameters.Add("$srvts", SqliteType.Integer);
            var pSeq = insertSample.Parameters.Add("$seq", SqliteType.Integer);
            var pVnum = insertSample.Parameters.Add("$vnum", SqliteType.Real);
            var pVtxt = insertSample.Parameters.Add("$vtxt", SqliteType.Text);
            var pQual = insertSample.Parameters.Add("$qual", SqliteType.Integer);
            var pUnit = insertSample.Parameters.Add("$unit", SqliteType.Text);
            var pAsset = insertSample.Parameters.Add("$asset", SqliteType.Text);
            var pHist = insertSample.Parameters.Add("$hist", SqliteType.Integer);
            insertSample.Prepare();

            using var selectBlock = _connection.CreateCommand();
            selectBlock.Transaction = tx;
            selectBlock.CommandText = "SELECT slots FROM samples_1m_blocks WHERE hour_ms = $hms AND tag_id = $tid;";
            var sHms = selectBlock.Parameters.Add("$hms", SqliteType.Integer);
            var sTid = selectBlock.Parameters.Add("$tid", SqliteType.Integer);
            selectBlock.Prepare();

            foreach (var s in samples)
            {
                var stsMs = s.SourceTimestamp.ToUnixTimeMilliseconds();
                var hasNumeric = TryExtractDouble(s.Value, out var numVal);

                pTag.Value = s.TagPath;
                pSts.Value = stsMs;
                pSrv.Value = s.ServerTimestamp.ToUnixTimeMilliseconds();
                pSeq.Value = s.Seq;
                pVnum.Value = hasNumeric ? numVal : DBNull.Value;
                pVtxt.Value = !hasNumeric && s.Value is not null ? Convert.ToString(s.Value, CultureInfo.InvariantCulture)! : DBNull.Value;
                pQual.Value = (int)s.Quality;
                pUnit.Value = s.Unit is not null ? s.Unit : DBNull.Value;
                pAsset.Value = s.G1AssetCode is not null ? s.G1AssetCode : DBNull.Value;
                pHist.Value = s.IsHistorical ? 1 : 0;

                var rows = insertSample.ExecuteNonQuery();
                if (rows > 0)
                {
                    inserted++;
                    if (hasNumeric && s.Quality != SampleQuality.Bad)
                    {
                        var tagId = GetOrCreateTagIdLocked(tx, s.TagPath);
                        var hourMs = FloorToBucketMs(stsMs, OneHourMs);
                        var minuteIdx = (int)((stsMs - hourMs) / OneMinuteMs);
                        var key = (hourMs, tagId);

                        if (!dirtyBlocks.TryGetValue(key, out var block))
                        {
                            sHms.Value = hourMs;
                            sTid.Value = tagId;
                            var existing = selectBlock.ExecuteScalar() as byte[];
                            block = existing is { Length: > 0 } ? existing : new byte[BlockByteLength];
                            dirtyBlocks[key] = block;
                        }

                        MergePointIntoBlock(block, minuteIdx, numVal, stsMs);
                    }
                }
            }

            if (dirtyBlocks.Count > 0)
            {
                FlushBlocksLocked(tx, dirtyBlocks);
            }

            tx.Commit();
            return inserted;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task BulkInsertMinuteAggregatesAsync(
        IEnumerable<(string TagPath, long BucketMs, double Sum, double Min, double Max, long LastTsMs, double LastVal, long Count)> rows,
        CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            using var tx = _connection.BeginTransaction();
            var blocks = new Dictionary<(long HourMs, int TagId), byte[]>();

            foreach (var r in rows)
            {
                var tagId = GetOrCreateTagIdLocked(tx, r.TagPath);
                var hourMs = FloorToBucketMs(r.BucketMs, OneHourMs);
                var minuteIdx = (int)((r.BucketMs - hourMs) / OneMinuteMs);
                var key = (hourMs, tagId);

                if (!blocks.TryGetValue(key, out var block))
                {
                    block = new byte[BlockByteLength];
                    blocks[key] = block;
                }

                var slots = MemoryMarshal.Cast<byte, MinuteSlot>(block.AsSpan());
                slots[minuteIdx] = new MinuteSlot
                {
                    Sum = r.Sum,
                    Min = r.Min,
                    Max = r.Max,
                    LastTsMs = r.LastTsMs,
                    LastVal = r.LastVal,
                    Count = r.Count
                };
            }

            FlushBlocksLocked(tx, blocks);
            tx.Commit();
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task WriteStateEventsAsync(IReadOnlyList<MachineStateEvent> events, CancellationToken cancellationToken = default)
    {
        if (events.Count == 0)
        {
            return;
        }

        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            using var tx = _connection.BeginTransaction();
            using var cmd = _connection.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT OR REPLACE INTO machine_state_events (machine_id, line_id, ts_ms, state, reason)
                VALUES ($mid, $lid, $ts, $st, $reason);
                """;
            var pMid = cmd.Parameters.Add("$mid", SqliteType.Text);
            var pLid = cmd.Parameters.Add("$lid", SqliteType.Text);
            var pTs = cmd.Parameters.Add("$ts", SqliteType.Integer);
            var pSt = cmd.Parameters.Add("$st", SqliteType.Integer);
            var pReason = cmd.Parameters.Add("$reason", SqliteType.Text);
            cmd.Prepare();

            foreach (var ev in events)
            {
                pMid.Value = ev.MachineId;
                pLid.Value = ev.LineId;
                pTs.Value = ev.TimestampUtc.ToUnixTimeMilliseconds();
                pSt.Value = (int)ev.RawState;
                pReason.Value = ev.Reason is not null ? ev.Reason : DBNull.Value;
                cmd.ExecuteNonQuery();
            }

            tx.Commit();
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<IReadOnlyList<MachineStateEvent>> QueryStateEventsAsync(
        string machineId,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var fromMs = fromUtc.ToUnixTimeMilliseconds();
            var toMs = toUtc.ToUnixTimeMilliseconds();
            var list = new List<MachineStateEvent>();

            using (var prevCmd = _connection.CreateCommand())
            {
                prevCmd.CommandText = """
                    SELECT machine_id, line_id, ts_ms, state, reason
                    FROM machine_state_events
                    WHERE machine_id = $mid AND ts_ms <= $from
                    ORDER BY ts_ms DESC
                    LIMIT 1;
                    """;
                prevCmd.Parameters.AddWithValue("$mid", machineId);
                prevCmd.Parameters.AddWithValue("$from", fromMs);
                using var r = prevCmd.ExecuteReader();
                if (r.Read())
                {
                    list.Add(ReadStateEvent(r));
                }
            }

            using (var rangeCmd = _connection.CreateCommand())
            {
                rangeCmd.CommandText = """
                    SELECT machine_id, line_id, ts_ms, state, reason
                    FROM machine_state_events
                    WHERE machine_id = $mid AND ts_ms > $from AND ts_ms <= $to
                    ORDER BY ts_ms ASC;
                    """;
                rangeCmd.Parameters.AddWithValue("$mid", machineId);
                rangeCmd.Parameters.AddWithValue("$from", fromMs);
                rangeCmd.Parameters.AddWithValue("$to", toMs);
                using var r = rangeCmd.ExecuteReader();
                while (r.Read())
                {
                    list.Add(ReadStateEvent(r));
                }
            }

            return list;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<ProductionDelta> QueryProductionDeltaAsync(
        string machineId,
        string goodPartsTagPath,
        string scrapPartsTagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var good = QueryCounterDeltaLocked(goodPartsTagPath, fromUtc.ToUnixTimeMilliseconds(), toUtc.ToUnixTimeMilliseconds());
            var scrap = QueryCounterDeltaLocked(scrapPartsTagPath, fromUtc.ToUnixTimeMilliseconds(), toUtc.ToUnixTimeMilliseconds());
            return new ProductionDelta(machineId, fromUtc, toUtc, good, scrap);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<IReadOnlyList<AggregatedSampleBucket>> QueryAggregatedSamplesAsync(
        string tagPath,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var fromMs = fromUtc.ToUnixTimeMilliseconds();
            var toMs = toUtc.ToUnixTimeMilliseconds();
            var bucketMs = Math.Max(1000L, (long)bucket.TotalMilliseconds);

            if (bucketMs >= OneMinuteMs)
            {
                return QueryFromHourlyBlocksLocked(tagPath, fromMs, toMs, agg, bucketMs);
            }

            return QueryFromRawSamplesLocked(tagPath, fromMs, toMs, agg, bucketMs);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<IReadOnlyDictionary<string, IReadOnlyList<AggregatedSampleBucket>>> QueryManyTagsAggregatedAsync(
        IReadOnlyList<string> tagPaths,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        AggregateFunction agg,
        TimeSpan bucket,
        CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var fromMs = fromUtc.ToUnixTimeMilliseconds();
            var toMs = toUtc.ToUnixTimeMilliseconds();
            var startMinuteMs = FloorToBucketMs(fromMs, OneMinuteMs);
            var startHourMs = FloorToBucketMs(fromMs, OneHourMs);
            var bucketMs = Math.Max(OneMinuteMs, (long)bucket.TotalMilliseconds);

            var maxTagId = 0;
            var matchedIds = new List<(int Id, string Path)>(tagPaths.Count);
            foreach (var p in tagPaths)
            {
                if (_tagIdByPath.TryGetValue(p, out var id))
                {
                    matchedIds.Add((id, p));
                    if (id > maxTagId)
                    {
                        maxTagId = id;
                    }
                }
            }

            if (matchedIds.Count == 0)
            {
                return new Dictionary<string, IReadOnlyList<AggregatedSampleBucket>>(StringComparer.Ordinal);
            }

            var estimatedMinutes = (int)Math.Clamp((toMs - fromMs) / OneMinuteMs + 1, 16, 1440);
            var bucketsByTagId = new List<AggregatedSampleBucket>?[maxTagId + 1];
            foreach (var (id, _) in matchedIds)
            {
                bucketsByTagId[id] = new List<AggregatedSampleBucket>(estimatedMinutes);
            }

            var blobBuffer = new byte[BlockByteLength];

            // Single sequential primary-key scan over only 500 x 24 = 12,000 hourly blocks!
            using var cmd = _connection.CreateCommand();
            cmd.CommandText = """
                SELECT hour_ms, tag_id, slots
                FROM samples_1m_blocks
                WHERE hour_ms >= $fromHour AND hour_ms < $to;
                """;
            cmd.Parameters.AddWithValue("$fromHour", startHourMs);
            cmd.Parameters.AddWithValue("$to", toMs);

            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                var tid = reader.GetInt32(1);
                if ((uint)tid >= (uint)bucketsByTagId.Length)
                {
                    continue;
                }

                var list = bucketsByTagId[tid];
                if (list is null)
                {
                    continue;
                }

                var hourMs = reader.GetInt64(0);
                var readBytes = reader.GetBytes(2, 0, blobBuffer, 0, BlockByteLength);
                if (readBytes < BlockByteLength)
                {
                    continue;
                }

                AppendHourBlock(blobBuffer, hourMs, startMinuteMs, toMs, agg, list);
            }

            var output = new Dictionary<string, IReadOnlyList<AggregatedSampleBucket>>(matchedIds.Count, StringComparer.Ordinal);
            foreach (var (id, path) in matchedIds)
            {
                var list = bucketsByTagId[id]!;
                if (list.Count > 0)
                {
                    output[path] = bucketMs > OneMinuteMs
                        ? RollUpBuckets(list, bucketMs, agg)
                        : list;
                }
            }

            return output;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<CompressionReport> CompressSamplesAsync(DateTimeOffset beforeUtc, CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var cutoffMs = beforeUtc.ToUnixTimeMilliseconds();
            var pointsByTag = new Dictionary<string, List<RawTimeSeriesPoint>>(StringComparer.Ordinal);

            using (var cmd = _connection.CreateCommand())
            {
                cmd.CommandText = """
                    SELECT tag_path, source_ts_ms, seq, COALESCE(value_num, 0.0), quality
                    FROM samples
                    WHERE source_ts_ms < $cutoff
                    ORDER BY tag_path ASC, source_ts_ms ASC, seq ASC;
                    """;
                cmd.Parameters.AddWithValue("$cutoff", cutoffMs);

                using var reader = cmd.ExecuteReader();
                while (reader.Read())
                {
                    var tag = reader.GetString(0);
                    if (!pointsByTag.TryGetValue(tag, out var list))
                    {
                        list = [];
                        pointsByTag[tag] = list;
                    }

                    list.Add(new RawTimeSeriesPoint(
                        reader.GetInt64(1),
                        reader.GetInt64(2),
                        reader.GetDouble(3),
                        (byte)reader.GetInt32(4)));
                }
            }

            long totalSamples = 0;
            long totalRawBytes = 0;
            long totalCompressedBytes = 0;

            using var tx = _connection.BeginTransaction();
            using var insertChunk = _connection.CreateCommand();
            insertChunk.Transaction = tx;
            insertChunk.CommandText = """
                INSERT OR REPLACE INTO compressed_chunks
                    (tag_path, chunk_start_ms, chunk_end_ms, sample_count, raw_bytes, compressed_bytes, payload)
                VALUES
                    ($tag, $start, $end, $cnt, $raw, $comp, $blob);
                """;
            var pTag = insertChunk.Parameters.Add("$tag", SqliteType.Text);
            var pStart = insertChunk.Parameters.Add("$start", SqliteType.Integer);
            var pEnd = insertChunk.Parameters.Add("$end", SqliteType.Integer);
            var pCnt = insertChunk.Parameters.Add("$cnt", SqliteType.Integer);
            var pRaw = insertChunk.Parameters.Add("$raw", SqliteType.Integer);
            var pComp = insertChunk.Parameters.Add("$comp", SqliteType.Integer);
            var pBlob = insertChunk.Parameters.Add("$blob", SqliteType.Blob);
            insertChunk.Prepare();

            foreach (var (tag, points) in pointsByTag)
            {
                var compressed = ColumnarChunkCompressor.Compress(points);
                var rawBytes = (long)points.Count * ColumnarChunkCompressor.RawPointBytes;

                pTag.Value = tag;
                pStart.Value = points[0].TimestampMs;
                pEnd.Value = points[^1].TimestampMs;
                pCnt.Value = points.Count;
                pRaw.Value = rawBytes;
                pComp.Value = compressed.Length;
                pBlob.Value = compressed;
                insertChunk.ExecuteNonQuery();

                totalSamples += points.Count;
                totalRawBytes += rawBytes;
                totalCompressedBytes += compressed.Length;
            }

            tx.Commit();

            var ratio = totalCompressedBytes > 0 ? (double)totalRawBytes / totalCompressedBytes : 1.0;
            _logger.LogInformation(
                "Compressed {Samples} samples across {Tags} tags: raw={RawBytes} B, compressed={CompBytes} B ({Ratio:F1}x).",
                totalSamples, pointsByTag.Count, totalRawBytes, totalCompressedBytes, ratio);

            return new CompressionReport(totalSamples, totalRawBytes, totalCompressedBytes, ratio);
        }
        finally
        {
            _dbLock.Release();
        }
    }

    private static void MergePointIntoBlock(byte[] block, int minuteIdx, double value, long sourceTsMs)
    {
        var slots = MemoryMarshal.Cast<byte, MinuteSlot>(block.AsSpan());
        ref var slot = ref slots[minuteIdx];
        if (slot.Count == 0)
        {
            slot.Sum = value;
            slot.Min = value;
            slot.Max = value;
            slot.LastTsMs = sourceTsMs;
            slot.LastVal = value;
            slot.Count = 1;
        }
        else
        {
            slot.Sum += value;
            if (value < slot.Min)
            {
                slot.Min = value;
            }

            if (value > slot.Max)
            {
                slot.Max = value;
            }

            if (sourceTsMs >= slot.LastTsMs)
            {
                slot.LastTsMs = sourceTsMs;
                slot.LastVal = value;
            }

            slot.Count++;
        }
    }

    private static void AppendHourBlock(
        byte[] blobBuffer,
        long hourMs,
        long fromMinMs,
        long toMs,
        AggregateFunction agg,
        List<AggregatedSampleBucket> target)
    {
        var slots = MemoryMarshal.Cast<byte, MinuteSlot>(blobBuffer.AsSpan());
        for (var m = 0; m < MinutesPerHour; m++)
        {
            ref readonly var slot = ref slots[m];
            if (slot.Count == 0)
            {
                continue;
            }

            var bMs = hourMs + (m * OneMinuteMs);
            if (bMs < fromMinMs || bMs >= toMs)
            {
                continue;
            }

            var avg = slot.Sum / slot.Count;
            target.Add(new AggregatedSampleBucket(
                DateTimeOffset.FromUnixTimeMilliseconds(bMs),
                SelectAggregate(agg, avg, slot.Min, slot.Max, slot.LastVal),
                slot.Min,
                slot.Max,
                avg,
                slot.LastVal,
                slot.Count));
        }
    }

    private void FlushBlocksLocked(SqliteTransaction tx, Dictionary<(long HourMs, int TagId), byte[]> blocks)
    {
        using var upsert = _connection.CreateCommand();
        upsert.Transaction = tx;
        upsert.CommandText = "INSERT OR REPLACE INTO samples_1m_blocks (hour_ms, tag_id, slots) VALUES ($hms, $tid, $blob);";
        var pHms = upsert.Parameters.Add("$hms", SqliteType.Integer);
        var pTid = upsert.Parameters.Add("$tid", SqliteType.Integer);
        var pBlob = upsert.Parameters.Add("$blob", SqliteType.Blob);
        upsert.Prepare();

        foreach (var ((hourMs, tagId), blob) in blocks)
        {
            pHms.Value = hourMs;
            pTid.Value = tagId;
            pBlob.Value = blob;
            upsert.ExecuteNonQuery();
        }
    }

    private List<AggregatedSampleBucket> QueryFromHourlyBlocksLocked(
        string tagPath,
        long fromMs,
        long toMs,
        AggregateFunction agg,
        long bucketMs)
    {
        if (!_tagIdByPath.TryGetValue(tagPath, out var tagId))
        {
            return [];
        }

        var startMinuteMs = FloorToBucketMs(fromMs, OneMinuteMs);
        var startHourMs = FloorToBucketMs(fromMs, OneHourMs);
        var blobBuffer = new byte[BlockByteLength];
        var minuteBuckets = new List<AggregatedSampleBucket>();

        using var cmd = _connection.CreateCommand();
        cmd.CommandText = """
            SELECT hour_ms, slots
            FROM samples_1m_blocks
            WHERE tag_id = $tid AND hour_ms >= $fromHour AND hour_ms < $to
            ORDER BY hour_ms ASC;
            """;
        cmd.Parameters.AddWithValue("$tid", tagId);
        cmd.Parameters.AddWithValue("$fromHour", startHourMs);
        cmd.Parameters.AddWithValue("$to", toMs);

        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var hourMs = reader.GetInt64(0);
            var readBytes = reader.GetBytes(1, 0, blobBuffer, 0, BlockByteLength);
            if (readBytes == BlockByteLength)
            {
                AppendHourBlock(blobBuffer, hourMs, startMinuteMs, toMs, agg, minuteBuckets);
            }
        }

        return bucketMs > OneMinuteMs
            ? RollUpBuckets(minuteBuckets, bucketMs, agg)
            : minuteBuckets;
    }

    private void LoadTagDictionaryLocked()
    {
        _tagIdByPath.Clear();
        _tagPathById.Clear();
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT tag_id, tag_path FROM tags;";
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var id = reader.GetInt32(0);
            var path = reader.GetString(1);
            _tagIdByPath[path] = id;
            _tagPathById[id] = path;
        }
    }

    private int GetOrCreateTagIdLocked(SqliteTransaction tx, string tagPath)
    {
        if (_tagIdByPath.TryGetValue(tagPath, out var existing))
        {
            return existing;
        }

        using var insertCmd = _connection.CreateCommand();
        insertCmd.Transaction = tx;
        insertCmd.CommandText = "INSERT OR IGNORE INTO tags (tag_path) VALUES ($path); SELECT tag_id FROM tags WHERE tag_path = $path;";
        insertCmd.Parameters.AddWithValue("$path", tagPath);
        var id = Convert.ToInt32(insertCmd.ExecuteScalar(), CultureInfo.InvariantCulture);

        _tagIdByPath[tagPath] = id;
        _tagPathById[id] = tagPath;
        return id;
    }

    private List<AggregatedSampleBucket> QueryFromRawSamplesLocked(
        string tagPath,
        long fromMs,
        long toMs,
        AggregateFunction agg,
        long bucketMs)
    {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = """
            SELECT source_ts_ms, value_num
            FROM samples
            WHERE tag_path = $tag AND source_ts_ms >= $from AND source_ts_ms < $to AND value_num IS NOT NULL AND quality != 2
            ORDER BY source_ts_ms ASC, seq ASC;
            """;
        cmd.Parameters.AddWithValue("$tag", tagPath);
        cmd.Parameters.AddWithValue("$from", fromMs);
        cmd.Parameters.AddWithValue("$to", toMs);

        var buckets = new Dictionary<long, (double Sum, double Min, double Max, double Last, long Count)>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var bMs = FloorToBucketMs(reader.GetInt64(0), bucketMs);
            var val = reader.GetDouble(1);
            if (!buckets.TryGetValue(bMs, out var acc))
            {
                buckets[bMs] = (val, val, val, val, 1);
            }
            else
            {
                buckets[bMs] = (acc.Sum + val, Math.Min(acc.Min, val), Math.Max(acc.Max, val), val, acc.Count + 1);
            }
        }

        return buckets
            .OrderBy(kv => kv.Key)
            .Select(kv =>
            {
                var avg = kv.Value.Sum / kv.Value.Count;
                return new AggregatedSampleBucket(
                    DateTimeOffset.FromUnixTimeMilliseconds(kv.Key),
                    SelectAggregate(agg, avg, kv.Value.Min, kv.Value.Max, kv.Value.Last),
                    kv.Value.Min, kv.Value.Max, avg, kv.Value.Last, kv.Value.Count);
            })
            .ToList();
    }

    private long QueryCounterDeltaLocked(string tagPath, long fromMs, long toMs)
    {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = """
            SELECT value_num
            FROM samples
            WHERE tag_path = $tag AND source_ts_ms >= $from AND source_ts_ms <= $to AND value_num IS NOT NULL
            ORDER BY source_ts_ms ASC, seq ASC;
            """;
        cmd.Parameters.AddWithValue("$tag", tagPath);
        cmd.Parameters.AddWithValue("$from", fromMs);
        cmd.Parameters.AddWithValue("$to", toMs);

        double? prev = null;
        long delta = 0;

        using (var prevCmd = _connection.CreateCommand())
        {
            prevCmd.CommandText = """
                SELECT value_num
                FROM samples
                WHERE tag_path = $tag AND source_ts_ms < $from AND value_num IS NOT NULL
                ORDER BY source_ts_ms DESC, seq DESC
                LIMIT 1;
                """;
            prevCmd.Parameters.AddWithValue("$tag", tagPath);
            prevCmd.Parameters.AddWithValue("$from", fromMs);
            var scalar = prevCmd.ExecuteScalar();
            if (scalar is not null && scalar != DBNull.Value)
            {
                prev = Convert.ToDouble(scalar, CultureInfo.InvariantCulture);
            }
        }

        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var cur = reader.GetDouble(0);
            if (prev is not null)
            {
                if (cur >= prev.Value)
                {
                    delta += (long)Math.Round(cur - prev.Value);
                }
                else
                {
                    delta += (long)Math.Round(cur);
                }
            }

            prev = cur;
        }

        return Math.Max(0L, delta);
    }

    private static List<AggregatedSampleBucket> RollUpBuckets(
        List<AggregatedSampleBucket> minuteBuckets,
        long targetBucketMs,
        AggregateFunction agg)
    {
        var grouped = new Dictionary<long, (double Sum, double Min, double Max, double Last, long Count)>();
        foreach (var b in minuteBuckets)
        {
            var key = FloorToBucketMs(b.BucketUtc.ToUnixTimeMilliseconds(), targetBucketMs);
            if (!grouped.TryGetValue(key, out var acc))
            {
                grouped[key] = (b.Avg * b.SampleCount, b.Min, b.Max, b.Last, b.SampleCount);
            }
            else
            {
                grouped[key] = (
                    acc.Sum + (b.Avg * b.SampleCount),
                    Math.Min(acc.Min, b.Min),
                    Math.Max(acc.Max, b.Max),
                    b.Last,
                    acc.Count + b.SampleCount);
            }
        }

        return grouped
            .OrderBy(kv => kv.Key)
            .Select(kv =>
            {
                var avg = kv.Value.Count > 0 ? kv.Value.Sum / kv.Value.Count : kv.Value.Last;
                return new AggregatedSampleBucket(
                    DateTimeOffset.FromUnixTimeMilliseconds(kv.Key),
                    SelectAggregate(agg, avg, kv.Value.Min, kv.Value.Max, kv.Value.Last),
                    kv.Value.Min, kv.Value.Max, avg, kv.Value.Last, kv.Value.Count);
            })
            .ToList();
    }

    private static MachineStateEvent ReadStateEvent(SqliteDataReader r) =>
        new(
            r.GetString(0),
            r.GetString(1),
            (OeeMachineState)r.GetInt32(3),
            DateTimeOffset.FromUnixTimeMilliseconds(r.GetInt64(2)),
            r.IsDBNull(4) ? null : r.GetString(4));

    private static double SelectAggregate(AggregateFunction agg, double avg, double min, double max, double last) =>
        agg switch
        {
            AggregateFunction.Min => min,
            AggregateFunction.Max => max,
            AggregateFunction.Last => last,
            _ => avg
        };

    private static long FloorToBucketMs(long tsMs, long bucketMs) => (tsMs / bucketMs) * bucketMs;

    private static bool TryExtractDouble(object? value, out double result)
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

    public ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return ValueTask.CompletedTask;
        }

        _disposed = true;
        _connection.Dispose();
        _dbLock.Dispose();
        return ValueTask.CompletedTask;
    }
}
