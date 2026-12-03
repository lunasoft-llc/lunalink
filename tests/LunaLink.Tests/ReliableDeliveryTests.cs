using System.Security.Cryptography;
using FluentAssertions;
using MessagePack;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

[CollectionDefinition("SCADA_DATA_DIR", DisableParallelization = true)]
public sealed class ScadaDataDirCollection;

[Collection("SCADA_DATA_DIR")]
public sealed class ReliableDeliveryTests : IDisposable
{
    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "lunalink-tests", Guid.NewGuid().ToString("N"));

    public ReliableDeliveryTests()
    {
        Directory.CreateDirectory(_dataDir);
        Environment.SetEnvironmentVariable("SCADA_DATA_DIR", _dataDir);
    }

    [Fact]
    public async Task Outbox_PersistsMonotonicSequenceAndOrderedBatches_AcrossRestart()
    {
        var first = CreateOutbox();
        await first.InitializeAsync();
        (await first.EnqueueBatchAsync([Delta(20)])).Should().Be(1);
        (await first.EnqueueBatchAsync([Delta(10)])).Should().Be(2);
        await first.DisposeAsync();

        var reopened = CreateOutbox();
        await reopened.InitializeAsync();
        (await reopened.EnqueueBatchAsync([Delta(30)])).Should().Be(3);
        var batches = await reopened.GetPendingSequenceBatchesAsync(10);

        batches.Select(x => x.Sequence).Should().Equal(1, 2, 3);
        batches.Select(x => x.Deltas[0].TimestampMs).Should().Equal(20, 10, 30);
        await reopened.DisposeAsync();
    }

    [Fact]
    public async Task Outbox_DoesNotDeleteUntilExplicitAcknowledgement()
    {
        var outbox = CreateOutbox();
        await outbox.InitializeAsync();
        await outbox.EnqueueBatchAsync([Delta(1)]);
        var batch = (await outbox.GetPendingSequenceBatchesAsync(1)).Single();

        (await outbox.GetPendingCountAsync()).Should().Be(1);
        await outbox.MarkAttemptAsync(batch.Id);
        (await outbox.GetPendingCountAsync()).Should().Be(1);
        await outbox.DeleteBatchAsync(batch.Id);
        (await outbox.GetPendingCountAsync()).Should().Be(0);
        await outbox.DisposeAsync();
    }

    [Fact]
    public async Task Outbox_ResyncSupersedesBacklogThroughBaselineSequence()
    {
        var outbox = CreateOutbox();
        await outbox.InitializeAsync();
        await outbox.EnqueueBatchAsync([Delta(1)]);
        await outbox.EnqueueBatchAsync([Delta(2)]);
        await outbox.EnqueueBatchAsync([Delta(3)]);

        var baseline = await outbox.GetLatestPendingSequenceAsync();
        baseline.Should().Be(3);
        (await outbox.DeleteThroughSequenceAsync(baseline!.Value)).Should().Be(3);
        (await outbox.GetPendingCountAsync()).Should().Be(0);

        (await outbox.EnqueueBatchAsync([Delta(4)])).Should().Be(4);
        await outbox.DisposeAsync();
    }

    [Fact]
    public async Task Outbox_QuarantinesCorruptDatabaseAndRecovers()
    {
        await File.WriteAllBytesAsync(Path.Combine(_dataDir, "outbox.db"), [1, 2, 3, 4, 5]);
        var outbox = CreateOutbox();

        await outbox.InitializeAsync();
        (await outbox.EnqueueBatchAsync([Delta(1)])).Should().Be(1);

        Directory.GetFiles(Path.Combine(_dataDir, "quarantine"), "outbox.db.*").Should().NotBeEmpty();
        await outbox.DisposeAsync();
    }

    [Fact]
    public async Task MasterInbox_DetectsDuplicateAndGapPersistently()
    {
        var inbox = new LunaLinkSqliteInboxStore();
        await inbox.InitializeAsync(CancellationToken.None);
        (await LunaLinkInboxRules.CheckAsync(inbox, "node-a", 1, CancellationToken.None)).Decision.Should().Be(InboxDecision.Accept);
        await inbox.CommitAsync("node-a", 1, CancellationToken.None);
        (await LunaLinkInboxRules.CheckAsync(inbox, "node-a", 1, CancellationToken.None)).Decision.Should().Be(InboxDecision.Duplicate);
        var gap = await LunaLinkInboxRules.CheckAsync(inbox, "node-a", 3, CancellationToken.None);
        gap.Decision.Should().Be(InboxDecision.Gap);
        gap.ExpectedSequence.Should().Be(2);
        await inbox.DisposeAsync();

        var reopened = new LunaLinkSqliteInboxStore();
        await reopened.InitializeAsync(CancellationToken.None);
        (await LunaLinkInboxRules.CheckAsync(reopened, "node-a", 2, CancellationToken.None)).Decision.Should().Be(InboxDecision.Accept);
        await reopened.DisposeAsync();
    }

    [Fact]
    public async Task MasterInbox_ResyncBaselineAdvancesPastUnavailableGap()
    {
        var inbox = new LunaLinkSqliteInboxStore();
        await inbox.InitializeAsync(CancellationToken.None);
        await inbox.CommitAsync("node-a", 10, CancellationToken.None);

        (await LunaLinkInboxRules.CheckAsync(inbox, "node-a", 50, CancellationToken.None)).Decision
            .Should().Be(InboxDecision.Gap);

        await inbox.CommitAsync("node-a", 50, CancellationToken.None);
        var next = await LunaLinkInboxRules.CheckAsync(inbox, "node-a", 51, CancellationToken.None);
        next.Decision.Should().Be(InboxDecision.Accept);
        next.ExpectedSequence.Should().Be(51);
        await inbox.DisposeAsync();
    }

    [Fact]
    public void TagDeltaMessage_PreservesResyncBaselineFlag()
    {
        var message = new TagDeltaMessage
        {
            NodeSequence = 50,
            IsResyncBaseline = true,
            Deltas = [Delta(50)]
        };

        var roundTrip = MessagePackSerializer.Deserialize<TagDeltaMessage>(
            MessagePackSerializer.Serialize(message));

        roundTrip.IsResyncBaseline.Should().BeTrue();
        roundTrip.NodeSequence.Should().Be(50);
        roundTrip.Deltas.Should().ContainSingle();
    }

    [Fact]
    public async Task NodeTracker_ClearsSequenceGapAfterSuccessfulResync()
    {
        var tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
        await using var connection = new LunaLinkConnection(
            new MemoryStream(),
            "test",
            NullLogger.Instance);
        tracker.RegisterConnection("node-a", connection);
        tracker.RecordSequenceGap("node-a", 10, 50);

        tracker.ResolveSequenceGap("node-a");

        var state = tracker.GetNode("node-a");
        state.Should().NotBeNull();
        state!.SequenceGapCount.Should().Be(0);
        state.LastExpectedSequence.Should().BeNull();
        state.LastReceivedSequence.Should().BeNull();
    }

    [Fact]
    public async Task Outbox_MigratesLegacyRowsWithoutLosingPendingData()
    {
        var path = Path.Combine(_dataDir, "outbox.db");
        await using (var db = new SqliteConnection($"Data Source={path};Pooling=False"))
        {
            await db.OpenAsync();
            await using var cmd = db.CreateCommand();
            cmd.CommandText = "CREATE TABLE outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,payload BLOB NOT NULL,created_at INTEGER NOT NULL);";
            await cmd.ExecuteNonQueryAsync();
            cmd.CommandText = "INSERT INTO outbox(payload,created_at) VALUES(@p,1)";
            cmd.Parameters.AddWithValue("@p", MessagePackSerializer.Serialize(new[] { Delta(7) }));
            await cmd.ExecuteNonQueryAsync();
        }

        var outbox = CreateOutbox();
        await outbox.InitializeAsync();
        var legacy = (await outbox.GetPendingSequenceBatchesAsync(10)).Single();
        legacy.Sequence.Should().Be(1);
        legacy.Deltas[0].TimestampMs.Should().Be(7);
        (await outbox.EnqueueBatchAsync([Delta(8)])).Should().Be(2);
        await outbox.DisposeAsync();
    }

    [Fact]
    public async Task Outbox_AcceptsNewBatchesAfterFullOutboxIsDrained()
    {
        var outbox = CreateOutbox(maxBytes: 512 * 1024);
        await outbox.InitializeAsync();
        var big = new TagDeltaItem
        {
            TagId = Guid.NewGuid().ToByteArray(),
            ValueBytes = RandomNumberGenerator.GetBytes(32 * 1024),
            DataType = (byte)LunaLinkDataType.Int16
        };

        var filled = false;
        for (var i = 0; i < 100 && !filled; i++)
        {
            try { await outbox.EnqueueBatchAsync([big]); }
            catch (IOException) { filled = true; }
        }
        filled.Should().BeTrue("the outbox limit must be reached for this test to be meaningful");

        var latest = await outbox.GetLatestPendingSequenceAsync();
        await outbox.DeleteThroughSequenceAsync(latest!.Value);

        var act = () => outbox.EnqueueBatchAsync([big]);
        await act.Should().NotThrowAsync("freed pages are reusable and must not count against the limit");
        await outbox.DisposeAsync();
    }

    [Fact]
    public async Task OfflineClient_QueuesEveryTag_WithoutAnyLicense()
    {
        var outbox = CreateOutbox();
        await outbox.InitializeAsync();
        var client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance,
            Options.Create(new LunaLinkOptions { MasterHost = "127.0.0.1" }), new FakeClientCallback(), outbox);
        var now = DateTimeOffset.UtcNow;
        var deltas = Enumerable.Range(0, 60)
            .Select(i => (Guid.NewGuid(), (string?)$"tag{i}", (object?)i, LunaLinkQuality.Good, now, LunaLinkDataType.Int32))
            .ToList();

        await client.SendTagDeltaAsync(deltas);

        var batch = (await outbox.GetPendingSequenceBatchesAsync(10)).Single();
        batch.Deltas.Should().HaveCount(60, "every tag is queued, offline and without a license key");
        await outbox.DisposeAsync();
    }

    private LunaLinkOutbox CreateOutbox(long maxBytes = 16 * 1024 * 1024) => new(
        Options.Create(new LunaLinkOptions { OutboxMaxBytes = maxBytes, OutboxRetentionDays = 7 }),
        NullLogger<LunaLinkOutbox>.Instance);

    private static TagDeltaItem Delta(long timestamp) => new()
    {
        TagId = Guid.NewGuid().ToByteArray(),
        ValueBytes = [1],
        TimestampMs = timestamp,
        Quality = (byte)LunaLinkQuality.Good,
        DataType = (byte)LunaLinkDataType.Int16
    };

    public void Dispose()
    {
        Environment.SetEnvironmentVariable("SCADA_DATA_DIR", null);
        if (Directory.Exists(_dataDir)) Directory.Delete(_dataDir, true);
    }
}
