using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

/// <summary>
/// Every enqueue applies the retention rule. Without an index on created_at that is a full scan of the outbox,
/// which made enqueueing slower the larger the backlog grew (about 1,100 batches/s empty, about 100 at 20,000).
/// </summary>
public sealed class OutboxRetentionTests
{
    private static readonly TagDeltaItem Item = new()
    {
        TagId = LunaLinkSerializer.GuidToBytes(Guid.NewGuid()),
        ValueBytes = LunaLinkValueEncoder.Encode(1, LunaLinkDataType.Int32),
        DataType = (byte)LunaLinkDataType.Int32
    };

    [Fact]
    public async Task RetentionQuery_UsesAnIndexInsteadOfScanningTheOutbox()
    {
        var path = Path.Combine(TestPaths.NewDir(), "outbox.db");
        await using (var outbox = NewOutbox(path))
            await outbox.EnqueueBatchAsync([Item]);

        await using var db = Open(path);
        await using var cmd = db.CreateCommand();
        cmd.CommandText = "EXPLAIN QUERY PLAN DELETE FROM outbox WHERE created_at < 0";
        var plan = new List<string>();
        await using (var reader = await cmd.ExecuteReaderAsync())
            while (await reader.ReadAsync()) plan.Add(reader.GetString(3));

        plan.Should().Contain(step => step.Contains("USING INDEX") || step.Contains("USING COVERING INDEX"),
            $"the plan was: {string.Join(" | ", plan)}");
    }

    [Fact]
    public async Task ExpiredBatches_AreMovedToQuarantineOnTheNextEnqueue()
    {
        var path = Path.Combine(TestPaths.NewDir(), "outbox.db");
        await using var outbox = NewOutbox(path);
        await outbox.EnqueueBatchAsync([Item]);
        await outbox.EnqueueBatchAsync([Item]);

        await using (var db = Open(path))
        await using (var age = db.CreateCommand())
        {
            // Make the first batch older than the 7-day retention.
            age.CommandText = "UPDATE outbox SET created_at = @old WHERE sequence = 1";
            age.Parameters.AddWithValue("@old", DateTimeOffset.UtcNow.AddDays(-8).ToUnixTimeMilliseconds());
            await age.ExecuteNonQueryAsync();
        }

        await outbox.EnqueueBatchAsync([Item]);

        var pending = await outbox.GetPendingSequenceBatchesAsync(10);
        pending.Select(b => b.Sequence).Should().Equal(2, 3);
        await using var check = Open(path);
        await using var q = check.CommandText("SELECT sequence, reason FROM quarantine");
        await using var reader = await q.ExecuteReaderAsync();
        (await reader.ReadAsync()).Should().BeTrue();
        reader.GetInt64(0).Should().Be(1);
        reader.GetString(1).Should().Be("retention-expired");
        (await reader.ReadAsync()).Should().BeFalse();
    }

    private static LunaLinkOutbox NewOutbox(string path) =>
        new(Options.Create(new LunaLinkOptions { OutboxRetentionDays = 7 }), NullLogger<LunaLinkOutbox>.Instance, path);

    private static SqliteConnection Open(string path)
    {
        var db = new SqliteConnection($"Data Source={path};Pooling=False");
        db.Open();
        return db;
    }
}

internal static class SqliteTestExtensions
{
    public static SqliteCommand CommandText(this SqliteConnection db, string sql)
    {
        var cmd = db.CreateCommand();
        cmd.CommandText = sql;
        return cmd;
    }
}
