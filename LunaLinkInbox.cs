using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace LunaLink;

internal enum InboxDecision { Accept, Duplicate, Gap }
internal sealed record InboxCheck(InboxDecision Decision, long ExpectedSequence);

/// <summary>A batch received from a node, as handed to a transactional inbox.</summary>
public sealed record LunaLinkInboundBatch(
    string NodeId,
    long NodeSequence,
    IReadOnlyList<LunaLinkDataPoint> Points,
    IReadOnlyList<LunaLinkEvent> Events,
    bool IsResyncBaseline);

/// <summary>
/// Durable master state: the highest processed NodeSequence per node (spec section 8.2), event
/// deduplication (8.7) and failover leases (8.8). Masters of a failover pair share one store.
/// </summary>
public interface ILunaLinkInboxStore
{
    Task InitializeAsync(CancellationToken ct);

    /// <summary>The highest fully processed sequence of the node, or null if none is stored.</summary>
    Task<long?> GetLastProcessedAsync(string nodeId, CancellationToken ct);

    /// <summary>Stores <paramref name="sequence"/> as processed. Never lowers the stored value.</summary>
    Task CommitAsync(string nodeId, long sequence, CancellationToken ct);

    /// <summary>Returns the ids among <paramref name="eventIds"/> that were not recorded before.</summary>
    Task<IReadOnlySet<Guid>> FilterNewEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct);

    /// <summary>Records event ids after the application processed them (spec section 8.7).</summary>
    Task RecordEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct);

    /// <summary>Takes or renews the lease for <paramref name="nodeId"/>. False if another master holds a valid lease.</summary>
    Task<bool> TryAcquireLeaseAsync(string nodeId, string masterId, TimeSpan duration, CancellationToken ct);

    /// <summary>Releases the lease if <paramref name="masterId"/> holds it.</summary>
    Task ReleaseLeaseAsync(string nodeId, string masterId, CancellationToken ct);
}

/// <summary>
/// Implemented by an <see cref="ILunaLinkInboxStore"/> that keeps its data in the application's own database.
/// The master then hands every accepted batch to <see cref="ProcessAndCommitAsync"/>, which must store the
/// values, the events and the new <c>last</c> sequence in one transaction. This makes delivery exactly once
/// (spec section 8.3). <see cref="ILunaLinkServerCallback.ProcessBatchAsync"/> is not called for such batches.
/// </summary>
/// <summary>
/// Optional: persists which node a TagId is bound to under name-based ownership (spec section 11.2), so the
/// binding survives a master restart. The SQLite store implements it.
/// </summary>
public interface ILunaLinkTagOwnerStore
{
    /// <summary>Binds the tag to the node if it is unbound and returns the node it is bound to.</summary>
    Task<string> ClaimTagAsync(Guid tagId, string nodeId, CancellationToken ct);
}

public interface ILunaLinkTransactionalInbox
{
    Task ProcessAndCommitAsync(LunaLinkInboundBatch batch, CancellationToken ct);
}

/// <summary>Default inbox store: one SQLite file. Several masters may share the file for failover.</summary>
public sealed class LunaLinkSqliteInboxStore : ILunaLinkInboxStore, ILunaLinkTagOwnerStore, IAsyncDisposable
{
    private readonly string _path;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private SqliteConnection? _db;

    public LunaLinkSqliteInboxStore(string? path = null)
    {
        _path = string.IsNullOrWhiteSpace(path) ? Path.Combine(LunaLinkPaths.DataDirectory, "master-inbox.db") : path;
    }

    /// <summary>File used by this store.</summary>
    public string DatabasePath => _path;

    public async Task InitializeAsync(CancellationToken ct)
    {
        if (_db != null) return;
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(_path))!);
        _db = new SqliteConnection($"Data Source={_path};Mode=ReadWriteCreate;Pooling=False;Default Timeout=10");
        await _db.OpenAsync(ct);
        await using var cmd = _db.CreateCommand();
        cmd.CommandText = """
            PRAGMA busy_timeout=10000;
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS node_sequence (
                node_id TEXT PRIMARY KEY,
                last_processed INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS node_lease (
                node_id TEXT PRIMARY KEY,
                master_id TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS seen_event (
                event_id BLOB PRIMARY KEY,
                seen_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tag_owner (
                tag_id BLOB PRIMARY KEY,
                node_id TEXT NOT NULL
            );
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<long?> GetLastProcessedAsync(string nodeId, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db!.CreateCommand();
            cmd.CommandText = "SELECT last_processed FROM node_sequence WHERE node_id=@n";
            cmd.Parameters.AddWithValue("@n", nodeId);
            var value = await cmd.ExecuteScalarAsync(ct);
            return value is null or DBNull ? null : Convert.ToInt64(value);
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

    public async Task<IReadOnlySet<Guid>> FilterNewEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct)
    {
        var result = new HashSet<Guid>();
        if (eventIds.Count == 0) return result;
        await _lock.WaitAsync(ct);
        try
        {
            foreach (var id in eventIds)
            {
                await using var cmd = _db!.CreateCommand();
                cmd.CommandText = "SELECT 1 FROM seen_event WHERE event_id=@id";
                cmd.Parameters.AddWithValue("@id", id.ToByteArray());
                if (await cmd.ExecuteScalarAsync(ct) == null) result.Add(id);
            }
            return result;
        }
        finally { _lock.Release(); }
    }

    public async Task<string> ClaimTagAsync(Guid tagId, string nodeId, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db!.CreateCommand();
            cmd.CommandText = """
                INSERT OR IGNORE INTO tag_owner(tag_id, node_id) VALUES(@t, @n);
                SELECT node_id FROM tag_owner WHERE tag_id=@t;
                """;
            cmd.Parameters.AddWithValue("@t", tagId.ToByteArray());
            cmd.Parameters.AddWithValue("@n", nodeId);
            return (string)(await cmd.ExecuteScalarAsync(ct))!;
        }
        finally { _lock.Release(); }
    }

    public async Task RecordEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct)
    {
        if (eventIds.Count == 0) return;
        await _lock.WaitAsync(ct);
        try
        {
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            await using var tx = (SqliteTransaction)await _db!.BeginTransactionAsync(ct);
            await using (var prune = _db.CreateCommand())
            {
                prune.Transaction = tx;
                prune.CommandText = "DELETE FROM seen_event WHERE seen_at < @cutoff";
                prune.Parameters.AddWithValue("@cutoff", now - (long)TimeSpan.FromDays(30).TotalMilliseconds);
                await prune.ExecuteNonQueryAsync(ct);
            }
            foreach (var id in eventIds)
            {
                await using var cmd = _db.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "INSERT OR IGNORE INTO seen_event(event_id, seen_at) VALUES(@id, @t)";
                cmd.Parameters.AddWithValue("@id", id.ToByteArray());
                cmd.Parameters.AddWithValue("@t", now);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
        }
        finally { _lock.Release(); }
    }

    public async Task<bool> TryAcquireLeaseAsync(string nodeId, string masterId, TimeSpan duration, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            await using var cmd = _db!.CreateCommand();
            // One statement, so two masters racing on the same file cannot both win.
            cmd.CommandText = """
                INSERT INTO node_lease(node_id, master_id, expires_at) VALUES(@n, @m, @e)
                ON CONFLICT(node_id) DO UPDATE SET master_id=@m, expires_at=@e
                WHERE node_lease.master_id=@m OR node_lease.expires_at < @now;
                SELECT master_id FROM node_lease WHERE node_id=@n;
                """;
            cmd.Parameters.AddWithValue("@n", nodeId);
            cmd.Parameters.AddWithValue("@m", masterId);
            cmd.Parameters.AddWithValue("@e", now + (long)duration.TotalMilliseconds);
            cmd.Parameters.AddWithValue("@now", now);
            var holder = Convert.ToString(await cmd.ExecuteScalarAsync(ct));
            return string.Equals(holder, masterId, StringComparison.Ordinal);
        }
        finally { _lock.Release(); }
    }

    public async Task ReleaseLeaseAsync(string nodeId, string masterId, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            await using var cmd = _db!.CreateCommand();
            cmd.CommandText = "DELETE FROM node_lease WHERE node_id=@n AND master_id=@m";
            cmd.Parameters.AddWithValue("@n", nodeId);
            cmd.Parameters.AddWithValue("@m", masterId);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        finally { _lock.Release(); }
    }

    public async ValueTask DisposeAsync()
    {
        if (_db != null) await _db.DisposeAsync();
        _db = null;
        _lock.Dispose();
    }
}

/// <summary>Applies the inbox rules of spec section 8.2 on top of an <see cref="ILunaLinkInboxStore"/>.</summary>
internal static class LunaLinkInboxRules
{
    public static async Task<InboxCheck> CheckAsync(ILunaLinkInboxStore store, string nodeId, long sequence, CancellationToken ct)
    {
        var last = await store.GetLastProcessedAsync(nodeId, ct);
        if (last == null)
        {
            // A master may be reinstalled while the node retains its durable outbox.
            // With no prior inbox state, the oldest batch still held by the node is
            // the only safe baseline; later packets remain strictly ordered from it.
            return new(InboxDecision.Accept, sequence);
        }

        var expected = checked(last.Value + 1);
        if (sequence <= last.Value) return new(InboxDecision.Duplicate, expected);
        if (sequence != expected) return new(InboxDecision.Gap, expected);
        return new(InboxDecision.Accept, expected);
    }
}
