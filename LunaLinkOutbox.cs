using System;
using System.IO;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MessagePack;

namespace LunaLink;

/// <summary>
/// SQLite-backed outbox for offline edge nodes.
/// When the Node cannot reach the Master, tag deltas are stored here.
/// On reconnect, they are replayed in order and cleared.
/// </summary>
public sealed class LunaLinkOutbox : IAsyncDisposable
{
    private readonly string _dbPath;
    private readonly ILogger<LunaLinkOutbox> _logger;
    private SqliteConnection? _db;
    private readonly SemaphoreSlim _lock = new(1, 1);

    public LunaLinkOutbox(IOptions<LunaLinkOptions> options, ILogger<LunaLinkOutbox> logger)
    {
        _logger = logger;
        var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ?? 
                      Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
        _dbPath = Path.Combine(dataDir, "outbox.db");
    }

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(_dbPath)!);
        _db = new SqliteConnection($"Data Source={_dbPath}");
        await _db.OpenAsync(ct);

        await using var cmd = _db.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload BLOB NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_outbox_created ON outbox(created_at);
            """;
        await cmd.ExecuteNonQueryAsync(ct);
        _logger.LogInformation("LunaLink Outbox initialized at {Path}", _dbPath);
    }

    public async Task EnqueueAsync(TagDeltaItem[] deltas, CancellationToken ct = default)
    {
        if (_db == null) return;

        var payload = MessagePackSerializer.Serialize(deltas);
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "INSERT INTO outbox (payload, created_at) VALUES (@p, @t)";
            cmd.Parameters.AddWithValue("@p", payload);
            cmd.Parameters.AddWithValue("@t", now);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    public async Task<List<TagDeltaItem>> DequeueAllAsync(CancellationToken ct = default)
    {
        if (_db == null) return [];

        await _lock.WaitAsync(ct);
        try
        {
            var all = new List<TagDeltaItem>();
            var ids = new List<long>();

            await using (var cmd = _db.CreateCommand())
            {
                cmd.CommandText = "SELECT id, payload FROM outbox ORDER BY created_at ASC LIMIT 10000";
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    ids.Add(reader.GetInt64(0));
                    var blob = (byte[])reader["payload"];
                    var items = MessagePackSerializer.Deserialize<TagDeltaItem[]>(blob);
                    all.AddRange(items);
                }
            }

            if (ids.Count > 0)
            {
                await using var del = _db.CreateCommand();
                del.CommandText = $"DELETE FROM outbox WHERE id IN ({string.Join(',', ids)})";
                await del.ExecuteNonQueryAsync(ct);
                _logger.LogInformation("LunaLink Outbox: Dequeued {Count} items ({Rows} rows)", all.Count, ids.Count);
            }

            return all;
        }
        finally { _lock.Release(); }
    }

    public async Task<List<(long Id, TagDeltaItem[] Deltas)>> GetPendingBatchesAsync(int limit, CancellationToken ct = default)
    {
        if (_db == null) return [];

        await _lock.WaitAsync(ct);
        try
        {
            var list = new List<(long, TagDeltaItem[])>();
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "SELECT id, payload FROM outbox ORDER BY created_at ASC LIMIT @limit";
            cmd.Parameters.AddWithValue("@limit", limit);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var id = reader.GetInt64(0);
                var blob = (byte[])reader["payload"];
                var items = MessagePackSerializer.Deserialize<TagDeltaItem[]>(blob);
                list.Add((id, items));
            }
            return list;
        }
        finally { _lock.Release(); }
    }

    public async Task DeleteBatchAsync(long id, CancellationToken ct = default)
    {
        if (_db == null) return;

        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db.CreateCommand();
            cmd.CommandText = "DELETE FROM outbox WHERE id = @id";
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
            return (long)(await cmd.ExecuteScalarAsync(ct) ?? 0L);
        }
        finally { _lock.Release(); }
    }

    public async ValueTask DisposeAsync()
    {
        if (_db != null)
            await _db.DisposeAsync();
        _lock.Dispose();
    }
}
