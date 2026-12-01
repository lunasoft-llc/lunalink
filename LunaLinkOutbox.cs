using MessagePack;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LunaLink;

public sealed record LunaLinkOutboxBatch(long Id, long Sequence, long CreatedAtMs, TagDeltaItem[] Deltas, int Attempts);
public sealed record LunaLinkOutboxStats(long PendingBatches, long PendingTagValues, long PendingBytes, double OldestAgeSeconds);

/// <summary>Durable, ordered node outbox. Records are deleted only after application-level master ACK.</summary>
public sealed class LunaLinkOutbox : IAsyncDisposable
{
    private readonly string _dbPath;
    private readonly LunaLinkOptions _options;
    private readonly ILogger<LunaLinkOutbox> _logger;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private SqliteConnection? _db;

    public LunaLinkOutbox(IOptions<LunaLinkOptions> options, ILogger<LunaLinkOutbox> logger)
    {
        _options = options.Value;
        _logger = logger;
        var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ??
                      Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
        _dbPath = Path.Combine(dataDir, "outbox.db");
    }

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        if (_db is not null) return;
        Directory.CreateDirectory(Path.GetDirectoryName(_dbPath)!);
        try
        {
            await OpenAndMigrateAsync(ct);
            await VerifyIntegrityAsync(ct);
        }
        catch (SqliteException ex)
        {
            _logger.LogCritical(ex, "LunaLink outbox is corrupt; moving it to quarantine and creating a new database.");
            if (_db != null) await _db.DisposeAsync();
            _db = null;
            QuarantineDatabase();
            await OpenAndMigrateAsync(ct);
        }
    }

    private async Task OpenAndMigrateAsync(CancellationToken ct)
    {
        _db = new SqliteConnection($"Data Source={_dbPath};Mode=ReadWriteCreate;Cache=Shared;Pooling=False");
        await _db.OpenAsync(ct);
        await using var cmd = _db.CreateCommand();
        cmd.CommandText = """
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT OR IGNORE INTO metadata(key, value) VALUES ('next_sequence', 1);
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sequence INTEGER,
                payload BLOB NOT NULL,
                created_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                item_count INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS quarantine (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sequence INTEGER,
                payload BLOB NOT NULL,
                created_at INTEGER NOT NULL,
                reason TEXT NOT NULL,
                quarantined_at INTEGER NOT NULL
            );
            """;
        await cmd.ExecuteNonQueryAsync(ct);
        await EnsureColumnAsync("sequence", "INTEGER", ct);
        await EnsureColumnAsync("attempts", "INTEGER NOT NULL DEFAULT 0", ct);
        await EnsureColumnAsync("item_count", "INTEGER NOT NULL DEFAULT 1", ct);
        await using var migrate = _db.CreateCommand();
        migrate.CommandText = """
            UPDATE outbox SET sequence=id WHERE sequence IS NULL;
            UPDATE metadata SET value=MAX(value, COALESCE((SELECT MAX(sequence)+1 FROM outbox), 1)) WHERE key='next_sequence';
            CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_sequence ON outbox(sequence);
            """;
        await migrate.ExecuteNonQueryAsync(ct);
        _logger.LogInformation("LunaLink outbox initialized at {Path}", _dbPath);
    }

    private async Task EnsureColumnAsync(string name, string declaration, CancellationToken ct)
    {
        await using var info = _db!.CreateCommand();
        info.CommandText = "PRAGMA table_info(outbox)";
        await using var reader = await info.ExecuteReaderAsync(ct);
        var found = false;
        while (await reader.ReadAsync(ct))
            found |= string.Equals(reader.GetString(1), name, StringComparison.OrdinalIgnoreCase);
        await reader.DisposeAsync();
        if (found) return;
        await using var alter = _db.CreateCommand();
        alter.CommandText = $"ALTER TABLE outbox ADD COLUMN {name} {declaration}";
        await alter.ExecuteNonQueryAsync(ct);
    }

    private async Task VerifyIntegrityAsync(CancellationToken ct)
    {
        await using var cmd = _db!.CreateCommand();
        cmd.CommandText = "PRAGMA quick_check";
        var result = Convert.ToString(await cmd.ExecuteScalarAsync(ct));
        if (!string.Equals(result, "ok", StringComparison.OrdinalIgnoreCase))
            throw new SqliteException($"SQLite integrity check failed: {result}", 11);
    }

    private void QuarantineDatabase()
    {
        var quarantineDir = Path.Combine(Path.GetDirectoryName(_dbPath)!, "quarantine");
        Directory.CreateDirectory(quarantineDir);
        var suffix = DateTimeOffset.UtcNow.ToString("yyyyMMddHHmmssfff");
        foreach (var source in new[] { _dbPath, _dbPath + "-wal", _dbPath + "-shm" })
        {
            if (File.Exists(source)) File.Move(source, Path.Combine(quarantineDir, Path.GetFileName(source) + "." + suffix), true);
        }
    }

    public async Task<long> EnqueueBatchAsync(TagDeltaItem[] deltas, CancellationToken ct = default)
    {
        if (_db == null) throw new InvalidOperationException("Outbox is not initialized.");
        var payload = MessagePackSerializer.Serialize(deltas);
        await _lock.WaitAsync(ct);
        try
        {
            await ApplyRetentionAsync(ct);
            var size = await GetDatabaseSizeAsync(ct);
            if (size + payload.Length > _options.OutboxMaxBytes)
                throw new IOException($"LunaLink outbox limit of {_options.OutboxMaxBytes} bytes would be exceeded.");

            await using var tx = await _db.BeginTransactionAsync(ct);
            long sequence;
            await using (var get = _db.CreateCommand())
            {
                get.Transaction = (SqliteTransaction)tx;
                get.CommandText = "SELECT value FROM metadata WHERE key='next_sequence'";
                sequence = Convert.ToInt64(await get.ExecuteScalarAsync(ct));
            }
            await using (var insert = _db.CreateCommand())
            {
                insert.Transaction = (SqliteTransaction)tx;
                insert.CommandText = "INSERT INTO outbox(sequence,payload,created_at,item_count) VALUES(@s,@p,@t,@c)";
                insert.Parameters.AddWithValue("@s", sequence);
                insert.Parameters.AddWithValue("@p", payload);
                insert.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                insert.Parameters.AddWithValue("@c", deltas.LongLength);
                await insert.ExecuteNonQueryAsync(ct);
            }
            await using (var advance = _db.CreateCommand())
            {
                advance.Transaction = (SqliteTransaction)tx;
                advance.CommandText = "UPDATE metadata SET value=@n WHERE key='next_sequence'";
                advance.Parameters.AddWithValue("@n", checked(sequence + 1));
                await advance.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
            return sequence;
        }
        finally { _lock.Release(); }
    }

    public async Task EnqueueAsync(TagDeltaItem[] deltas, CancellationToken ct = default) =>
        _ = await EnqueueBatchAsync(deltas, ct);

    public async Task<List<LunaLinkOutboxBatch>> GetPendingSequenceBatchesAsync(int limit, CancellationToken ct = default)
    {
        if (_db == null) return [];
        await _lock.WaitAsync(ct);
        try
        {
            var result = new List<LunaLinkOutboxBatch>();
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT id,sequence,created_at,payload,attempts FROM outbox ORDER BY sequence LIMIT @limit";
            cmd.Parameters.AddWithValue("@limit", limit);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                result.Add(new(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2),
                    MessagePackSerializer.Deserialize<TagDeltaItem[]>((byte[])reader[3]), reader.GetInt32(4)));
            return result;
        }
        finally { _lock.Release(); }
    }

    public async Task<List<(long Id, TagDeltaItem[] Deltas)>> GetPendingBatchesAsync(int limit, CancellationToken ct = default) =>
        (await GetPendingSequenceBatchesAsync(limit, ct)).Select(x => (x.Id, x.Deltas)).ToList();

    public async Task MarkAttemptAsync(long id, CancellationToken ct = default) =>
        await ExecuteByIdAsync("UPDATE outbox SET attempts=attempts+1 WHERE id=@id", id, ct);

    public async Task DeleteBatchAsync(long id, CancellationToken ct = default) =>
        await ExecuteByIdAsync("DELETE FROM outbox WHERE id=@id", id, ct);

    public async Task<long?> GetLatestPendingSequenceAsync(CancellationToken ct = default)
    {
        if (_db == null) return null;
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT MAX(sequence) FROM outbox";
            var value = await cmd.ExecuteScalarAsync(ct);
            return value is null or DBNull ? null : Convert.ToInt64(value);
        }
        finally { _lock.Release(); }
    }

    public async Task<int> DeleteThroughSequenceAsync(long sequence, CancellationToken ct = default)
    {
        if (_db == null) return 0;
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "DELETE FROM outbox WHERE sequence <= @sequence";
            cmd.Parameters.AddWithValue("@sequence", sequence);
            return await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    private async Task ExecuteByIdAsync(string sql, long id, CancellationToken ct)
    {
        if (_db == null) return;
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.AddWithValue("@id", id);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    public async Task<long> GetPendingCountAsync(CancellationToken ct = default)
    {
        if (_db == null) return 0;
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM outbox";
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        }
        finally { _lock.Release(); }
    }

    public async Task<LunaLinkOutboxStats> GetStatsAsync(CancellationToken ct = default)
    {
        if (_db == null) return new(0, 0, 0, 0);
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = """
                SELECT COUNT(*), COALESCE(SUM(item_count),0), COALESCE(SUM(LENGTH(payload)),0), MIN(created_at)
                FROM outbox
                """;
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            var batches = reader.GetInt64(0);
            var tagValues = reader.GetInt64(1);
            var bytes = reader.GetInt64(2);
            var oldestAge = reader.IsDBNull(3)
                ? 0
                : Math.Max(0, (DateTimeOffset.UtcNow -
                    DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(3))).TotalSeconds);
            return new(batches, tagValues, bytes, oldestAge);
        }
        finally { _lock.Release(); }
    }

    public async Task<List<TagDeltaItem>> DequeueAllAsync(CancellationToken ct = default)
    {
        var batches = await GetPendingSequenceBatchesAsync(10_000, ct);
        foreach (var batch in batches) await DeleteBatchAsync(batch.Id, ct);
        return batches.SelectMany(x => x.Deltas).ToList();
    }

    private async Task ApplyRetentionAsync(CancellationToken ct)
    {
        if (_options.OutboxRetentionDays <= 0) return;
        var cutoff = DateTimeOffset.UtcNow.AddDays(-_options.OutboxRetentionDays).ToUnixTimeMilliseconds();
        await using var cmd = _db!.CreateCommand();
        cmd.CommandText = """
            INSERT INTO quarantine(sequence,payload,created_at,reason,quarantined_at)
              SELECT sequence,payload,created_at,'retention-expired',@now FROM outbox WHERE created_at < @cutoff;
            DELETE FROM outbox WHERE created_at < @cutoff;
            """;
        cmd.Parameters.AddWithValue("@cutoff", cutoff);
        cmd.Parameters.AddWithValue("@now", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        var affected = await cmd.ExecuteNonQueryAsync(ct);
        if (affected > 0) _logger.LogCritical("LunaLink outbox retention quarantined expired records; operator review is required.");
    }

    // Bytes actually in use. Pages freed by deleted batches stay in the file on the
    // freelist and are reused by SQLite, so they must not count against the limit.
    private async Task<long> GetDatabaseSizeAsync(CancellationToken ct)
    {
        await using var cmd = _db!.CreateCommand();
        cmd.CommandText = "SELECT (page_count - freelist_count) * page_size FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()";
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    public async ValueTask DisposeAsync()
    {
        if (_db != null) await _db.DisposeAsync();
        _lock.Dispose();
    }
}
