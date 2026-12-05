using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

/// <summary>
/// Publishing must not depend on the outbox being opened first. Since .NET 10, BackgroundService.StartAsync runs
/// ExecuteAsync in the background, so LunaLinkClient.StartAsync returns before the client has opened its outbox.
/// </summary>
public sealed class OutboxInitializationTests
{
    [Fact]
    public async Task SendTagDeltaAsync_RightAfterStartAsync_IsDeliveredWithoutCallingInitializeAsync()
    {
        await using var master = await TestMaster.StartAsync();
        var tag = Guid.NewGuid();

        var clients = new List<TestClient>();
        try
        {
            for (var run = 0; run < 10; run++)
            {
                var client = await TestClient.StartAsync(master.Port, $"node-init-{run}", waitRegistered: false);
                clients.Add(client);
                await client.SendAsync((tag, "T", run, LunaLinkDataType.Int32));
            }

            await ServerIntegrationTests.WaitUntilAsync(
                () => Enumerable.Range(0, 10).All(r => master.Callback.Points.Any(p => p.NodeId == $"node-init-{r}")),
                "a value published right after StartAsync was not delivered", 30_000);
        }
        finally
        {
            foreach (var client in clients) await client.DisposeAsync();
        }
    }

    [Fact]
    public async Task SendEventAsync_RightAfterStartAsync_DoesNotThrow()
    {
        await using var master = await TestMaster.StartAsync();
        await using var client = await TestClient.StartAsync(master.Port, "node-init-event", waitRegistered: false);

        var send = () => client.Client.SendEventAsync(LunaLinkEvent.Create(1, "hello"));

        await send.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ConcurrentEnqueueAndInitialize_OpenTheOutboxOnceAndKeepSequencesUnique()
    {
        var dir = TestPaths.NewDir();
        var options = Options.Create(new LunaLinkOptions());
        await using var outbox = new LunaLinkOutbox(options, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
        var item = new TagDeltaItem
        {
            TagId = LunaLinkSerializer.GuidToBytes(Guid.NewGuid()),
            ValueBytes = LunaLinkValueEncoder.Encode(1, LunaLinkDataType.Int32),
            DataType = (byte)LunaLinkDataType.Int32
        };

        var work = Enumerable.Range(0, 32).Select(i => Task.Run(async () =>
        {
            if (i % 4 == 0) await outbox.InitializeAsync();
            return await outbox.EnqueueBatchAsync([item]);
        }));
        var sequences = await Task.WhenAll(work);

        sequences.Should().OnlyHaveUniqueItems();
        sequences.Should().BeEquivalentTo(Enumerable.Range(1, 32).Select(i => (long)i));
        (await outbox.GetPendingCountAsync()).Should().Be(32);
    }
}
