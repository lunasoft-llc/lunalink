using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace LunaLink;

internal enum InboxDecision { Accept, Duplicate, Gap }
internal sealed record InboxCheck(InboxDecision Decision, long ExpectedSequence);

/// <summary>Persists the highest fully processed sequence for each node.</summary>
internal sealed class LunaLinkInbox : IAsyncDisposable
{
    private readonly string _path;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private SqliteConnection? _db;

    public LunaLinkInbox(ILogger logger)
    {
        _logger = logger;
        var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ??
                      Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
        _path = Path.Combine(dataDir, "master-inbox.db");
    }

    public async Task InitializeAsync(CancellationToken ct)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
        _db = new SqliteConnection($"Data Source={_path};Mode=ReadWriteCreate;Cache=Shared;Pooling=False");
        await _db.OpenAsync(ct);
        await using var cmd = _db.CreateCommand();
        cmd.CommandText = """
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS node_sequence (
                node_id TEXT PRIMARY KEY,
                last_processed INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<InboxCheck> CheckAsync(string nodeId, long sequence, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db!.CreateCommand();
            cmd.CommandText = "SELECT last_processed FROM node_sequence WHERE node_id=@n";
            cmd.Parameters.AddWithValue("@n", nodeId);
            var value = await cmd.ExecuteScalarAsync(ct);
            if (value == null)
            {
                // A master may be reinstalled while the node retains its durable outbox.
                // With no prior inbox state, the oldest batch still held by the node is
                // the only safe baseline; later packets remain strictly ordered from it.
                return new(InboxDecision.Accept, sequence);
            }

            var last = Convert.ToInt64(value);
            var expected = checked(last + 1);
            if (sequence <= last) return new(InboxDecision.Duplicate, expected);
            if (sequence != expected) return new(InboxDecision.Gap, expected);
            return new(InboxDecision.Accept, expected);
        }
        finally { _lock.Release(); }
    }

    public async Task CommitAsync(string nodeId, long sequence, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db!.CreateCommand();
            cmd.CommandText = """
                INSERT INTO node_sequence(node_id,last_processed,updated_at) VALUES(@n,@s,@t)
                ON CONFLICT(node_id) DO UPDATE SET last_processed=@s,updated_at=@t
                WHERE last_processed < @s;
                """;
            cmd.Parameters.AddWithValue("@n", nodeId);
            cmd.Parameters.AddWithValue("@s", sequence);
            cmd.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    public async ValueTask DisposeAsync()
    {
        if (_db != null) await _db.DisposeAsync();
        _lock.Dispose();
    }
}
