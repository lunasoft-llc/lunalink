using MessagePack;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LunaLink;

public sealed record LunaLinkOutboxBatch(long Id, long Sequence, long CreatedAtMs, TagDeltaItem[] Deltas, int Attempts, EventItem[]? Events = null);
public sealed record LunaLinkOutboxStats(long PendingBatches, long PendingTagValues, long PendingBytes, double OldestAgeSeconds);

/// <summary>Durable, ordered node outbox. Records are deleted only after application-level master ACK.</summary>
public sealed class LunaLinkOutbox : IAsyncDisposable
{
    private readonly string _dbPath;
    private readonly LunaLinkOptions _options;
    private readonly ILogger<LunaLinkOutbox> _logger;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private SqliteConnection? _db;
    private readonly object _initGate = new();
    private Task? _initialization;

    /// <summary>Test-only fault injection (for example a full disk).</summary>
    internal ILunaLinkFaultInjector? FaultInjector { get; set; }

    public LunaLinkOutbox(IOptions<LunaLinkOptions> options, ILogger<LunaLinkOutbox> logger)
        : this(options, logger, null)
    {
    }

    /// <summary>Creates an outbox at <paramref name="path"/>; null uses <c>outbox.db</c> in the data directory.</summary>
    public LunaLinkOutbox(IOptions<LunaLinkOptions> options, ILogger<LunaLinkOutbox> logger, string? path)
    {
        _options = options.Value;
        _logger = logger;
        _dbPath = string.IsNullOrWhiteSpace(path) ? Path.Combine(LunaLinkPaths.DataDirectory, "outbox.db") : path;
    }

    /// <summary>
    /// Opens the outbox database. Safe to call more than once and from several threads: every caller waits for
    /// the same initialization. Enqueueing initializes the outbox on demand, so calling this first is optional.
    /// </summary>
    public Task InitializeAsync(CancellationToken ct = default)
    {
        Task initialization;
        lock (_initGate)
        {
            if (_initialization is null || _initialization.IsFaulted || _initialization.IsCanceled)
                _initialization = Task.Run(() => InitializeCoreAsync(ct), CancellationToken.None);
            initialization = _initialization;
        }
        return initialization.IsCompletedSuccessfully ? Task.CompletedTask : initialization.WaitAsync(ct);
    }

    /// <summary>True once the database is open and migrated.</summary>
    [System.Diagnostics.CodeAnalysis.MemberNotNullWhen(true, nameof(_db))]
    private bool IsReady => Volatile.Read(ref _initialization) is { IsCompletedSuccessfully: true };

    private async Task InitializeCoreAsync(CancellationToken ct)
    {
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
            CREATE TABLE IF NOT EXISTS pending_event (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload BLOB NOT NULL,
                created_at INTEGER NOT NULL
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
        await EnsureColumnAsync("events", "BLOB", ct);
        await using var migrate = _db.CreateCommand();
        migrate.CommandText = """
            UPDATE outbox SET sequence=id WHERE sequence IS NULL;
            UPDATE metadata SET value=MAX(value, COALESCE((SELECT MAX(sequence)+1 FROM outbox), 1)) WHERE key='next_sequence';
            CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_sequence ON outbox(sequence);
            -- Retention runs on every enqueue; without this index it scans the whole outbox each time.
            CREATE INDEX IF NOT EXISTS idx_outbox_created_at ON outbox(created_at);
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

    public Task<long> EnqueueBatchAsync(TagDeltaItem[] deltas, CancellationToken ct = default) =>
        EnqueueBatchAsync(deltas, null, ct);

    /// <summary>Persists a batch of values and, optionally, events (spec section 8.7) under the next NodeSequence.</summary>
    public async Task<long> EnqueueBatchAsync(TagDeltaItem[] deltas, EventItem[]? events, CancellationToken ct = default)
    {
        await InitializeAsync(ct);
        if (!IsReady) throw new InvalidOperationException("Outbox could not be initialized.");
        var payload = MessagePackSerializer.Serialize(deltas);
        var eventPayload = events is { Length: > 0 } ? MessagePackSerializer.Serialize(events) : null;
        await _lock.WaitAsync(ct);
        try
        {
            FaultInjector?.BeforeOutboxWrite();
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
                insert.CommandText = "INSERT INTO outbox(sequence,payload,created_at,item_count,events) VALUES(@s,@p,@t,@c,@e)";
                insert.Parameters.AddWithValue("@s", sequence);
                insert.Parameters.AddWithValue("@p", payload);
                insert.Parameters.AddWithValue("@e", (object?)eventPayload ?? DBNull.Value);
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
        if (!IsReady) return [];
        await _lock.WaitAsync(ct);
        try
        {
            var result = new List<LunaLinkOutboxBatch>();
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT id,sequence,created_at,payload,attempts,events FROM outbox ORDER BY sequence LIMIT @limit";
            cmd.Parameters.AddWithValue("@limit", limit);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                result.Add(new(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2),
                    MessagePackSerializer.Deserialize<TagDeltaItem[]>((byte[])reader[3]), reader.GetInt32(4),
                    reader.IsDBNull(5) ? null : MessagePackSerializer.Deserialize<EventItem[]>((byte[])reader[5])));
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
        if (!IsReady) return null;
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
        if (!IsReady) return 0;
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
        if (!IsReady) return;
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

    /// <summary>Events of every batch up to and including <paramref name="sequence"/> (a resync baseline must carry them).</summary>
    public async Task<EventItem[]> GetEventsThroughSequenceAsync(long sequence, CancellationToken ct = default)
    {
        if (!IsReady) return [];
        await _lock.WaitAsync(ct);
        try
        {
            var result = new List<EventItem>();
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT events FROM outbox WHERE sequence <= @s AND events IS NOT NULL ORDER BY sequence";
            cmd.Parameters.AddWithValue("@s", sequence);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                result.AddRange(MessagePackSerializer.Deserialize<EventItem[]>((byte[])reader[0]));
            return [.. result];
        }
        finally { _lock.Release(); }
    }

    /// <summary>Keeps an event durable until a master with <c>events-v1</c> accepts the session (spec section 8.7).</summary>
    public async Task EnqueuePendingEventAsync(EventItem item, CancellationToken ct = default)
    {
        await InitializeAsync(ct);
        if (!IsReady) throw new InvalidOperationException("Outbox could not be initialized.");
        await _lock.WaitAsync(ct);
        try
        {
            FaultInjector?.BeforeOutboxWrite();
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "INSERT INTO pending_event(payload, created_at) VALUES(@p, @t)";
            cmd.Parameters.AddWithValue("@p", MessagePackSerializer.Serialize(item));
            cmd.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    /// <summary>Number of events waiting for a master with <c>events-v1</c>.</summary>
    public async Task<long> GetPendingEventCountAsync(CancellationToken ct = default)
    {
        if (!IsReady) return 0;
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM pending_event";
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        }
        finally { _lock.Release(); }
    }

    /// <summary>Moves waiting events into one outbox batch, atomically. Returns the number moved.</summary>
    public async Task<int> MovePendingEventsToOutboxAsync(CancellationToken ct = default)
    {
        if (!IsReady) return 0;
        await _lock.WaitAsync(ct);
        try
        {
            await using var tx = (SqliteTransaction)await _db.BeginTransactionAsync(ct);
            var events = new List<EventItem>();
            await using (var read = _db.CreateCommand())
            {
                read.Transaction = tx;
                read.CommandText = "SELECT payload FROM pending_event ORDER BY id";
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    events.Add(MessagePackSerializer.Deserialize<EventItem>((byte[])reader[0]));
            }
            if (events.Count == 0) return 0;
            long sequence;
            await using (var get = _db.CreateCommand())
            {
                get.Transaction = tx;
                get.CommandText = "SELECT value FROM metadata WHERE key='next_sequence'";
                sequence = Convert.ToInt64(await get.ExecuteScalarAsync(ct));
            }
            await using (var insert = _db.CreateCommand())
            {
                insert.Transaction = tx;
                insert.CommandText = """
                    INSERT INTO outbox(sequence,payload,created_at,item_count,events) VALUES(@s,@p,@t,0,@e);
                    UPDATE metadata SET value=@n WHERE key='next_sequence';
                    DELETE FROM pending_event;
                    """;
                insert.Parameters.AddWithValue("@s", sequence);
                insert.Parameters.AddWithValue("@p", MessagePackSerializer.Serialize(Array.Empty<TagDeltaItem>()));
                insert.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                insert.Parameters.AddWithValue("@e", MessagePackSerializer.Serialize(events.ToArray()));
                insert.Parameters.AddWithValue("@n", checked(sequence + 1));
                await insert.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
            return events.Count;
        }
        finally { _lock.Release(); }
    }

    public async Task<long> GetPendingCountAsync(CancellationToken ct = default)
    {
        if (!IsReady) return 0;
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
        if (!IsReady) return new(0, 0, 0, 0);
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
        // Do not close the connection under an initialization that is still running.
        var initialization = Volatile.Read(ref _initialization);
        if (initialization != null)
            await initialization.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (_db != null) await _db.DisposeAsync();
        _lock.Dispose();
    }
}
