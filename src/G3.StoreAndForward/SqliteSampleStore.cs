using System.Globalization;
using G3.Core.Configuration;
using G3.Core.Models;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace G3.StoreAndForward;

public sealed record QueuedSampleRow(long Id, Sample Sample);

public sealed record StoreMetrics(
    long QueuedCount,
    long EstimatedQueuedBytes,
    long DiskUsageBytes,
    long EnqueuedTotal,
    long DrainedTotal,
    long EvictedTotal,
    long IncomingDroppedTotal);

/// <summary>
/// Disk-backed store-and-forward queue using SQLite in WAL mode (ADR-308).
/// Enforces explicit disk/row limits by evicting oldest low-priority samples first
/// and NEVER evicting Alarm-priority samples.
/// </summary>
public sealed class SqliteSampleStore : IAsyncDisposable
{
    private const int ValNull = 0;
    private const int ValDouble = 1;
    private const int ValLong = 2;
    private const int ValBool = 3;
    private const int ValString = 4;

    private readonly StoreAndForwardConfig _config;
    private readonly ILogger<SqliteSampleStore> _logger;
    private readonly SemaphoreSlim _dbLock = new(1, 1);
    private readonly SqliteConnection _connection;

    private long _queuedCount;
    private long _estimatedBytes;
    private long _enqueuedTotal;
    private long _drainedTotal;
    private long _evictedTotal;
    private long _incomingDroppedTotal;
    private bool _disposed;

    public event Action<StoreMetrics>? DiskPolicyEvictionOccurred;

    public string DatabasePath { get; }
    public long QueuedCount => Interlocked.Read(ref _queuedCount);
    public long EvictedTotal => Interlocked.Read(ref _evictedTotal);
    public long IncomingDroppedTotal => Interlocked.Read(ref _incomingDroppedTotal);

    public SqliteSampleStore(StoreAndForwardConfig config, ILogger<SqliteSampleStore> logger)
    {
        _config = config;
        _logger = logger;
        DatabasePath = Path.GetFullPath(config.DatabasePath);

        var dir = Path.GetDirectoryName(DatabasePath);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        var connStr = new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false
        }.ToString();

        _connection = new SqliteConnection(connStr);
        _connection.Open();

        InitializeSchema();
        RefreshCountersFromDb();
    }

    public StoreMetrics GetMetrics() =>
        new(
            Interlocked.Read(ref _queuedCount),
            Interlocked.Read(ref _estimatedBytes),
            GetDiskUsageBytes(),
            Interlocked.Read(ref _enqueuedTotal),
            Interlocked.Read(ref _drainedTotal),
            Interlocked.Read(ref _evictedTotal),
            Interlocked.Read(ref _incomingDroppedTotal));

    public string GetJournalMode()
    {
        _dbLock.Wait();
        try
        {
            using var cmd = _connection.CreateCommand();
            cmd.CommandText = "PRAGMA journal_mode;";
            return Convert.ToString(cmd.ExecuteScalar(), CultureInfo.InvariantCulture) ?? string.Empty;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public long GetDiskUsageBytes()
    {
        long total = 0;
        foreach (var path in new[] { DatabasePath, $"{DatabasePath}-wal", $"{DatabasePath}-shm" })
        {
            try
            {
                if (File.Exists(path))
                {
                    total += new FileInfo(path).Length;
                }
            }
            catch (IOException)
            {
                // Ignore transient file access during checkpoint.
            }
        }

        return total;
    }

    public Task<int> EnqueueAsync(Sample sample, CancellationToken cancellationToken = default) =>
        EnqueueBatchAsync([sample], cancellationToken);

    public async Task<int> EnqueueBatchAsync(IReadOnlyList<Sample> samples, CancellationToken cancellationToken = default)
    {
        if (samples.Count == 0)
        {
            return 0;
        }

        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var evictionTriggered = false;
            var inserted = 0;

            using var tx = _connection.BeginTransaction();
            using var insertCmd = _connection.CreateCommand();
            insertCmd.Transaction = tx;
            insertCmd.CommandText = """
                INSERT INTO sample_queue
                    (tag_path, val_kind, val_num, val_int, val_text, quality, priority, source_ts_ms, server_ts_ms, tag_seq, unit, g1_asset_code, est_bytes)
                VALUES
                    ($tag, $vk, $vnum, $vint, $vtxt, $qual, $prio, $sts, $srvts, $tseq, $unit, $asset, $bytes);
                """;

            var pTag = insertCmd.Parameters.Add("$tag", SqliteType.Text);
            var pVk = insertCmd.Parameters.Add("$vk", SqliteType.Integer);
            var pVnum = insertCmd.Parameters.Add("$vnum", SqliteType.Real);
            var pVint = insertCmd.Parameters.Add("$vint", SqliteType.Integer);
            var pVtxt = insertCmd.Parameters.Add("$vtxt", SqliteType.Text);
            var pQual = insertCmd.Parameters.Add("$qual", SqliteType.Integer);
            var pPrio = insertCmd.Parameters.Add("$prio", SqliteType.Integer);
            var pSts = insertCmd.Parameters.Add("$sts", SqliteType.Integer);
            var pSrvTs = insertCmd.Parameters.Add("$srvts", SqliteType.Integer);
            var pTseq = insertCmd.Parameters.Add("$tseq", SqliteType.Integer);
            var pUnit = insertCmd.Parameters.Add("$unit", SqliteType.Text);
            var pAsset = insertCmd.Parameters.Add("$asset", SqliteType.Text);
            var pBytes = insertCmd.Parameters.Add("$bytes", SqliteType.Integer);
            insertCmd.Prepare();

            var batchEstimatedBytes = samples.Sum(EstimateSampleBytes);

            // Enforce disk and row budgets before inserting batch
            if (IsOverBudget(_queuedCount + samples.Count, _estimatedBytes + batchEstimatedBytes))
            {
                var evicted = EvictLowestPriorityLocked(tx, samples.Count, batchEstimatedBytes);
                if (evicted > 0)
                {
                    evictionTriggered = true;
                }
            }

            foreach (var sample in samples)
            {
                var estBytes = EstimateSampleBytes(sample);

                // If still over budget after exhausting all non-alarm evictions:
                // NEVER drop Alarms; gracefully drop incoming non-alarm samples and emit metric.
                if (sample.Priority < SamplePriority.Alarm &&
                    IsOverBudget(_queuedCount + 1, _estimatedBytes + estBytes))
                {
                    var evictedMore = EvictLowestPriorityLocked(tx, 1, estBytes);
                    if (evictedMore > 0)
                    {
                        evictionTriggered = true;
                    }

                    if (IsOverBudget(_queuedCount + 1, _estimatedBytes + estBytes))
                    {
                        Interlocked.Increment(ref _incomingDroppedTotal);
                        evictionTriggered = true;
                        continue;
                    }
                }

                BindValue(sample.Value, pVk, pVnum, pVint, pVtxt);
                pTag.Value = sample.TagPath;
                pQual.Value = (int)sample.Quality;
                pPrio.Value = (int)sample.Priority;
                pSts.Value = sample.SourceTimestamp.ToUnixTimeMilliseconds();
                pSrvTs.Value = sample.ServerTimestamp.ToUnixTimeMilliseconds();
                pTseq.Value = sample.Seq;
                pUnit.Value = sample.Unit is not null ? sample.Unit : DBNull.Value;
                pAsset.Value = sample.G1AssetCode is not null ? sample.G1AssetCode : DBNull.Value;
                pBytes.Value = estBytes;

                insertCmd.ExecuteNonQuery();
                inserted++;
                Interlocked.Increment(ref _queuedCount);
                Interlocked.Add(ref _estimatedBytes, estBytes);
                Interlocked.Increment(ref _enqueuedTotal);
            }

            tx.Commit();

            if (evictionTriggered)
            {
                var metrics = GetMetrics();
                _logger.LogWarning(
                    "Store-and-forward disk/row limit policy active: queued={Queued}, estBytes={EstBytes}/{MaxBytes}, evictedTotal={Evicted}, incomingDropped={Dropped}.",
                    metrics.QueuedCount, metrics.EstimatedQueuedBytes, _config.MaxDiskBytes, metrics.EvictedTotal, metrics.IncomingDroppedTotal);
                DiskPolicyEvictionOccurred?.Invoke(metrics);
            }

            return inserted;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<IReadOnlyList<QueuedSampleRow>> PeekBatchAsync(int maxBatchSize, CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            using var cmd = _connection.CreateCommand();
            cmd.CommandText = """
                SELECT id, tag_path, val_kind, val_num, val_int, val_text, quality, priority, source_ts_ms, server_ts_ms, tag_seq, unit, g1_asset_code
                FROM sample_queue
                ORDER BY id ASC
                LIMIT $limit;
                """;
            cmd.Parameters.AddWithValue("$limit", Math.Max(1, maxBatchSize));

            var rows = new List<QueuedSampleRow>(Math.Min(maxBatchSize, 512));
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                var id = reader.GetInt64(0);
                var tagPath = reader.GetString(1);
                var valKind = reader.GetInt32(2);
                object? val = valKind switch
                {
                    ValNull => null,
                    ValDouble => reader.GetDouble(3),
                    ValLong => reader.GetInt64(4),
                    ValBool => reader.GetInt64(4) != 0,
                    ValString => reader.GetString(5),
                    _ => null
                };

                var sample = new Sample
                {
                    TagPath = tagPath,
                    Value = val,
                    Quality = (SampleQuality)reader.GetInt32(6),
                    Priority = (SamplePriority)reader.GetInt32(7),
                    SourceTimestamp = DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(8)),
                    ServerTimestamp = DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(9)),
                    Seq = reader.GetInt64(10),
                    Unit = reader.IsDBNull(11) ? null : reader.GetString(11),
                    G1AssetCode = reader.IsDBNull(12) ? null : reader.GetString(12),
                    IsHistorical = true
                };

                rows.Add(new QueuedSampleRow(id, sample));
            }

            return rows;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task<int> AcknowledgeDrainedAsync(IReadOnlyList<QueuedSampleRow> rows, CancellationToken cancellationToken = default)
    {
        if (rows.Count == 0)
        {
            return 0;
        }

        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            var maxId = rows[^1].Id;
            var minId = rows[0].Id;

            using var tx = _connection.BeginTransaction();

            long deletedBytes;
            using (var sumCmd = _connection.CreateCommand())
            {
                sumCmd.Transaction = tx;
                sumCmd.CommandText = "SELECT COALESCE(SUM(est_bytes), 0) FROM sample_queue WHERE id >= $minId AND id <= $maxId;";
                sumCmd.Parameters.AddWithValue("$minId", minId);
                sumCmd.Parameters.AddWithValue("$maxId", maxId);
                deletedBytes = Convert.ToInt64(sumCmd.ExecuteScalar(), CultureInfo.InvariantCulture);
            }

            int deletedCount;
            using (var delCmd = _connection.CreateCommand())
            {
                delCmd.Transaction = tx;
                delCmd.CommandText = "DELETE FROM sample_queue WHERE id >= $minId AND id <= $maxId;";
                delCmd.Parameters.AddWithValue("$minId", minId);
                delCmd.Parameters.AddWithValue("$maxId", maxId);
                deletedCount = delCmd.ExecuteNonQuery();
            }

            tx.Commit();

            if (deletedCount > 0)
            {
                Interlocked.Add(ref _queuedCount, -deletedCount);
                Interlocked.Add(ref _estimatedBytes, -deletedBytes);
                Interlocked.Add(ref _drainedTotal, deletedCount);
            }

            return deletedCount;
        }
        finally
        {
            _dbLock.Release();
        }
    }

    public async Task CheckpointAsync(CancellationToken cancellationToken = default)
    {
        await _dbLock.WaitAsync(cancellationToken);
        try
        {
            using var cmd = _connection.CreateCommand();
            cmd.CommandText = "PRAGMA wal_checkpoint(TRUNCATE); PRAGMA incremental_vacuum;";
            cmd.ExecuteNonQuery();
        }
        finally
        {
            _dbLock.Release();
        }
    }

    private bool IsOverBudget(long candidateRows, long candidateBytes) =>
        (_config.MaxDiskBytes > 0 && candidateBytes > _config.MaxDiskBytes) ||
        (_config.MaxRows > 0 && candidateRows > _config.MaxRows);

    private int EvictLowestPriorityLocked(SqliteTransaction tx, long neededRows, long neededBytes)
    {
        var totalEvicted = 0;
        const int chunkLimit = 500;

        while (IsOverBudget(_queuedCount + neededRows, _estimatedBytes + neededBytes))
        {
            // NEVER evict Alarm priority (priority = 2)
            var idsToDelete = new List<long>(chunkLimit);
            long bytesToReclaim = 0;

            using (var selectCmd = _connection.CreateCommand())
            {
                selectCmd.Transaction = tx;
                selectCmd.CommandText = """
                    SELECT id, est_bytes
                    FROM sample_queue
                    WHERE priority < $alarmPriority
                    ORDER BY priority ASC, id ASC
                    LIMIT $limit;
                    """;
                selectCmd.Parameters.AddWithValue("$alarmPriority", (int)SamplePriority.Alarm);
                selectCmd.Parameters.AddWithValue("$limit", chunkLimit);

                using var reader = selectCmd.ExecuteReader();
                while (reader.Read())
                {
                    idsToDelete.Add(reader.GetInt64(0));
                    bytesToReclaim += reader.GetInt64(1);
                    if (!IsOverBudget(_queuedCount - idsToDelete.Count + neededRows, _estimatedBytes - bytesToReclaim + neededBytes))
                    {
                        break;
                    }
                }
            }

            if (idsToDelete.Count == 0)
            {
                break; // Only Alarm rows remain; stop evicting.
            }

            using (var delCmd = _connection.CreateCommand())
            {
                delCmd.Transaction = tx;
                delCmd.CommandText = $"DELETE FROM sample_queue WHERE id IN ({string.Join(',', idsToDelete)});";
                var deleted = delCmd.ExecuteNonQuery();
                totalEvicted += deleted;
                Interlocked.Add(ref _queuedCount, -deleted);
                Interlocked.Add(ref _estimatedBytes, -bytesToReclaim);
                Interlocked.Add(ref _evictedTotal, deleted);
            }
        }

        return totalEvicted;
    }

    private void InitializeSchema()
    {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = """
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA temp_store = MEMORY;
            PRAGMA busy_timeout = 5000;
            PRAGMA auto_vacuum = INCREMENTAL;

            CREATE TABLE IF NOT EXISTS sample_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tag_path TEXT NOT NULL,
                val_kind INTEGER NOT NULL,
                val_num REAL NULL,
                val_int INTEGER NULL,
                val_text TEXT NULL,
                quality INTEGER NOT NULL,
                priority INTEGER NOT NULL,
                source_ts_ms INTEGER NOT NULL,
                server_ts_ms INTEGER NOT NULL,
                tag_seq INTEGER NOT NULL,
                unit TEXT NULL,
                g1_asset_code TEXT NULL,
                est_bytes INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_queue_evict ON sample_queue (priority, id);
            """;
        cmd.ExecuteNonQuery();
    }

    private void RefreshCountersFromDb()
    {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*), COALESCE(SUM(est_bytes), 0) FROM sample_queue;";
        using var reader = cmd.ExecuteReader();
        if (reader.Read())
        {
            _queuedCount = reader.GetInt64(0);
            _estimatedBytes = reader.GetInt64(1);
        }
    }

    private static void BindValue(
        object? value,
        SqliteParameter pVk,
        SqliteParameter pVnum,
        SqliteParameter pVint,
        SqliteParameter pVtxt)
    {
        pVnum.Value = DBNull.Value;
        pVint.Value = DBNull.Value;
        pVtxt.Value = DBNull.Value;

        switch (value)
        {
            case null:
                pVk.Value = ValNull;
                break;
            case bool b:
                pVk.Value = ValBool;
                pVint.Value = b ? 1L : 0L;
                break;
            case string s:
                pVk.Value = ValString;
                pVtxt.Value = s;
                break;
            case int i:
                pVk.Value = ValLong;
                pVint.Value = (long)i;
                break;
            case uint ui:
                pVk.Value = ValLong;
                pVint.Value = (long)ui;
                break;
            case short sh:
                pVk.Value = ValLong;
                pVint.Value = (long)sh;
                break;
            case ushort ush:
                pVk.Value = ValLong;
                pVint.Value = (long)ush;
                break;
            case long l:
                pVk.Value = ValLong;
                pVint.Value = l;
                break;
            case float f:
                pVk.Value = ValDouble;
                pVnum.Value = (double)f;
                break;
            case double d:
                pVk.Value = ValDouble;
                pVnum.Value = d;
                break;
            default:
                pVk.Value = ValString;
                pVtxt.Value = Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
                break;
        }
    }

    public static long EstimateSampleBytes(Sample sample)
    {
        long size = 96 + sample.TagPath.Length;
        if (sample.Unit is not null)
        {
            size += sample.Unit.Length;
        }

        if (sample.G1AssetCode is not null)
        {
            size += sample.G1AssetCode.Length;
        }

        if (sample.Value is string s)
        {
            size += s.Length;
        }

        return size;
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
