using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net.Sockets;
using FluentAssertions;
using MessagePack;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

[Collection("Telemetry")]
public sealed class ReliabilityTests
{
    // C8: a node moves to the standby master when the active master fails; nothing is lost or repeated.
    [Fact]
    public async Task Failover_MovesTheNodeToTheStandbyWithoutLossOrDuplicates()
    {
        var shared = Path.Combine(TestPaths.NewDir(), "shared-inbox.db");
        var callback = new RecordingServerCallback();
        var a = await TestMaster.StartAsync(o => { o.InboxPath = shared; o.EnableFailoverLeases = true; o.MasterId = "A"; o.LeaseSeconds = 3; }, callback: callback);
        await using var b = await TestMaster.StartAsync(o => { o.InboxPath = shared; o.EnableFailoverLeases = true; o.MasterId = "B"; o.LeaseSeconds = 3; }, callback: callback);

        await using var client = await TestClient.StartAsync(a.Port, "node-fo", o =>
        {
            o.MasterEndpoints = [$"127.0.0.1:{a.Port}", $"127.0.0.1:{b.Port}"];
            o.HeartbeatIntervalSeconds = 1;
        });
        client.Client.CurrentMasterEndpoint.Should().EndWith($":{a.Port}");

        var tag = Guid.NewGuid();
        for (var i = 0; i < 20; i++) await client.SendAsync((tag, "T", i, LunaLinkDataType.Int32));
        await ServerIntegrationTests.WaitUntilAsync(() => callback.Points.Count >= 20, "first values not delivered");

        var failedAt = DateTime.UtcNow;
        await a.DisposeAsync();
        for (var i = 20; i < 40; i++) await client.SendAsync((tag, "T", i, LunaLinkDataType.Int32));

        await ServerIntegrationTests.WaitUntilAsync(() => callback.Points.Count >= 40, "node did not move to the standby", 30_000);
        (DateTime.UtcNow - failedAt).Should().BeLessThan(TimeSpan.FromSeconds(30));
        client.Client.CurrentMasterEndpoint.Should().EndWith($":{b.Port}");
        await Task.Delay(500);
        callback.Points.Select(p => (int)p.Point.Value!).Should().Equal(Enumerable.Range(0, 40));
    }

    [Fact]
    public async Task Failover_TheStandbyRefusesANodeLeasedByTheActiveMaster()
    {
        var shared = Path.Combine(TestPaths.NewDir(), "shared-inbox.db");
        await using var a = await TestMaster.StartAsync(o => { o.InboxPath = shared; o.EnableFailoverLeases = true; o.MasterId = "A"; });
        await using var b = await TestMaster.StartAsync(o => { o.InboxPath = shared; o.EnableFailoverLeases = true; o.MasterId = "B"; });
        await using var nodeA = await TestNode.ConnectAsync(a.Port);
        (await nodeA.HelloAsync("node-x", "test-token")).Accepted.Should().BeTrue();

        await using var nodeB = await TestNode.ConnectAsync(b.Port);
        var ack = await nodeB.HelloAsync("node-x", "test-token");
        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().StartWith("leased-by-other-master");
    }

    [Fact]
    public async Task Leases_ExpireAndCanBeTakenOver()
    {
        await using var store = new LunaLinkSqliteInboxStore(Path.Combine(TestPaths.NewDir(), "l.db"));
        await store.InitializeAsync(default);
        (await store.TryAcquireLeaseAsync("n", "A", TimeSpan.FromMilliseconds(300), default)).Should().BeTrue();
        (await store.TryAcquireLeaseAsync("n", "B", TimeSpan.FromSeconds(5), default)).Should().BeFalse();
        (await store.TryAcquireLeaseAsync("n", "A", TimeSpan.FromMilliseconds(300), default)).Should().BeTrue("the holder renews");
        await Task.Delay(500);
        (await store.TryAcquireLeaseAsync("n", "B", TimeSpan.FromSeconds(5), default)).Should().BeTrue("the lease expired");
        await store.ReleaseLeaseAsync("n", "B", default);
        (await store.TryAcquireLeaseAsync("n", "A", TimeSpan.FromSeconds(5), default)).Should().BeTrue();
    }

    // B1: metrics.
    [Fact]
    public async Task Metrics_AreExportedThroughTheLunaLinkMeter()
    {
        var measurements = new ConcurrentDictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) => { if (instrument.Meter.Name == "LunaLink") l.EnableMeasurementEvents(instrument); };
        listener.SetMeasurementEventCallback<long>((i, v, _, _) => measurements.AddOrUpdate(i.Name, v, (_, old) => old + v));
        listener.SetMeasurementEventCallback<double>((i, _, _, _) => measurements.AddOrUpdate(i.Name, 1, (_, old) => old + 1));
        listener.SetMeasurementEventCallback<int>((i, v, _, _) => measurements.AddOrUpdate(i.Name, v, (_, old) => old + v));
        listener.Start();

        await using var master = await TestMaster.StartAsync();
        await using (var client = await TestClient.StartAsync(master.Port, "node-metrics"))
        {
            await client.SendAsync((Guid.NewGuid(), "T", 1, LunaLinkDataType.Int32), (Guid.NewGuid(), "U", 2, LunaLinkDataType.Int32));
            await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 2, "values not delivered");
            await ServerIntegrationTests.WaitUntilAsync(() => measurements.ContainsKey("lunalink.node.ack_latency"), "no ack latency");
            listener.RecordObservableInstruments();
        }
        await using var rejected = await TestNode.ConnectAsync(master.Port);
        await rejected.HelloAsync("node-bad", "wrong");

        measurements.Should().ContainKey("lunalink.master.batches");
        measurements["lunalink.master.values"].Should().BeGreaterThanOrEqualTo(2);
        measurements.Should().ContainKey("lunalink.node.batches_acked");
        measurements.Should().ContainKey("lunalink.master.nodes_connected");
        measurements.Should().ContainKey("lunalink.node.outbox_batches");
        await ServerIntegrationTests.WaitUntilAsync(() => measurements.ContainsKey("lunalink.master.hello_rejected"), "rejection not counted");
        await ServerIntegrationTests.WaitUntilAsync(() => measurements.ContainsKey("lunalink.master.disconnects"), "disconnect not counted");
    }

    [Fact]
    public async Task HealthChecks_ReportMasterAndNodeState()
    {
        await using var master = await TestMaster.StartAsync();
        var masterCheck = new LunaLinkServerHealthCheck(master.Server, master.Tracker);
        (await masterCheck.CheckHealthAsync(new HealthCheckContext())).Status.Should().Be(HealthStatus.Healthy);

        await using var client = await TestClient.StartAsync(master.Port, "node-health", o => o.HealthOutboxBatchThreshold = 2);
        var nodeCheck = new LunaLinkClientHealthCheck(client.Client, client.Outbox, Options.Create(client.Options));
        (await nodeCheck.CheckHealthAsync(new HealthCheckContext())).Status.Should().Be(HealthStatus.Healthy);

        await master.Server.StopAsync(default);
        await ServerIntegrationTests.WaitUntilAsync(() => !client.Client.IsRegistered, "node did not notice");
        (await masterCheck.CheckHealthAsync(new HealthCheckContext())).Status.Should().Be(HealthStatus.Unhealthy);
        (await nodeCheck.CheckHealthAsync(new HealthCheckContext())).Status.Should().Be(HealthStatus.Unhealthy);
        master.Tracker.GetNodeStatus("node-health")!.State.Should().NotBe(LunaLinkNodeConnectionState.Online);
    }

    [Fact]
    public async Task NodeStatus_IsAvailablePerNode()
    {
        await using var master = await TestMaster.StartAsync();
        await using var client = await TestClient.StartAsync(master.Port, "node-status");
        await client.SendAsync((Guid.NewGuid(), "T", 1, LunaLinkDataType.Int32));
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 1, "value not delivered");
        var status = master.Tracker.GetNodeStatus("node-status")!;
        status.State.Should().Be(LunaLinkNodeConnectionState.Online);
        master.Tracker.GetAllNodeStatuses().Should().ContainSingle(s => s.NodeId == "node-status");
    }

    // B3: transactional inbox under crash injection.
    private sealed class CrashingTransactionalStore : ILunaLinkInboxStore, ILunaLinkTransactionalInbox
    {
        private readonly object _gate = new();
        private readonly Dictionary<string, long> _last = new();
        private readonly HashSet<Guid> _events = new();
        private readonly Random _random = new(7);
        public readonly List<int> Applied = new();
        public int Crashes;

        public Task InitializeAsync(CancellationToken ct) => Task.CompletedTask;

        public Task<long?> GetLastProcessedAsync(string nodeId, CancellationToken ct)
        {
            lock (_gate) return Task.FromResult(_last.TryGetValue(nodeId, out var v) ? v : (long?)null);
        }

        public Task CommitAsync(string nodeId, long sequence, CancellationToken ct)
        {
            lock (_gate) _last[nodeId] = sequence;
            return Task.CompletedTask;
        }

        public Task<IReadOnlySet<Guid>> FilterNewEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct)
        {
            lock (_gate) return Task.FromResult<IReadOnlySet<Guid>>(eventIds.Where(e => !_events.Contains(e)).ToHashSet());
        }

        public Task RecordEventsAsync(IReadOnlyCollection<Guid> eventIds, CancellationToken ct)
        {
            lock (_gate) _events.UnionWith(eventIds);
            return Task.CompletedTask;
        }

        public Task<bool> TryAcquireLeaseAsync(string nodeId, string masterId, TimeSpan duration, CancellationToken ct) => Task.FromResult(true);
        public Task ReleaseLeaseAsync(string nodeId, string masterId, CancellationToken ct) => Task.CompletedTask;

        public Task ProcessAndCommitAsync(LunaLinkInboundBatch batch, CancellationToken ct)
        {
            lock (_gate)
            {
                // One "database transaction": the values and the sequence commit together or not at all.
                var staged = new List<int>(Applied);
                staged.AddRange(batch.Points.Select(p => (int)p.Value!));
                if (_random.NextDouble() < 0.25)
                {
                    Crashes++;
                    throw new IOException("injected crash before commit");
                }
                Applied.Clear();
                Applied.AddRange(staged);
                _last[batch.NodeId] = batch.NodeSequence;
            }
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task TransactionalInbox_GivesExactlyOnceUnderInjectedCrashes()
    {
        var store = new CrashingTransactionalStore();
        await using var master = await TestMaster.StartAsync(store: store);
        await using var client = await TestClient.StartAsync(master.Port, "node-tx");
        var tag = Guid.NewGuid();
        for (var i = 0; i < 60; i++) await client.SendAsync((tag, "T", i, LunaLinkDataType.Int32));

        await ServerIntegrationTests.WaitUntilAsync(() => { lock (store) return store.Applied.Count >= 60; }, "not all batches committed", 60_000);
        await Task.Delay(500);
        store.Crashes.Should().BeGreaterThan(0);
        store.Applied.Should().Equal(Enumerable.Range(0, 60), "no value may be applied twice or lost");
        master.Callback.Points.Should().BeEmpty("the batch callback is bypassed for a transactional store");
    }

    // B4: robustness against hostile input.
    [Fact]
    public async Task Server_SurvivesRandomAndMutatedFrames()
    {
        await using var master = await TestMaster.StartAsync(o => { o.FailedHelloLimit = 1000; o.MaxUnauthenticatedConnectionsPerIp = 1000; });
        var random = new Random(2026);
        var validHello = ProtocolErrorTests.RawFrame(1, LunaLinkMessageType.Hello,
            LunaLinkSerializer.Serialize(new HelloMessage { NodeId = "fuzz", NodeName = "fuzz", AuthToken = "test-token", Capabilities = ["caps-v1"] }).payload);

        for (var i = 0; i < 200; i++)
        {
            byte[] input;
            if (i % 2 == 0)
            {
                input = new byte[random.Next(1, 200)];
                random.NextBytes(input);
            }
            else
            {
                input = (byte[])validHello.Clone();
                for (var m = 0; m < 1 + random.Next(4); m++) input[random.Next(input.Length)] = (byte)random.Next(256);
            }
            try
            {
                using var socket = new TcpClient();
                await socket.ConnectAsync("127.0.0.1", master.Port);
                await socket.GetStream().WriteAsync(input);
                socket.Client.Shutdown(SocketShutdown.Send);
                var buffer = new byte[4096];
                using var cts = new CancellationTokenSource(1500);
                try { while (await socket.GetStream().ReadAsync(buffer, cts.Token) > 0) { } } catch { }
            }
            catch (SocketException) { }
            catch (IOException) { }
        }

        master.Server.IsListening.Should().BeTrue();
        await using var client = await TestClient.StartAsync(master.Port, "node-after-fuzz");
        await client.SendAsync((Guid.NewGuid(), "T", 1, LunaLinkDataType.Int32));
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 1, "server no longer works after fuzzing");
    }

    [Fact]
    public void Decoders_ThrowOnlyExpectedExceptionsOnRandomInput()
    {
        var random = new Random(99);
        for (var i = 0; i < 5000; i++)
        {
            var data = new byte[random.Next(0, 64)];
            random.NextBytes(data);
            var flags = (LunaLinkFlags)random.Next(0, 4);
            Expect(() => LunaLinkSerializer.Deserialize<TagDeltaMessage>(data, flags, lz4Block: random.Next(2) == 0));
            Expect(() => LunaLinkSerializer.Deserialize<HelloMessage>(data, LunaLinkFlags.None));
            Expect(() => LunaLinkSerializer.DecodeLz4Block(data));
            Expect(() => LunaLinkValueEncoder.Decode(data, (LunaLinkDataType)random.Next(0, 14)));
            LunaLinkFrame.TryReadHeader(data, out _, out _, out _, out _, out _, out _);
        }
    }

    // Found by the fuzz harness: a nil payload or a nil array element decoded to null and crashed handlers.
    [Fact]
    public void Decoder_RejectsNilMessagesAndNilElements()
    {
        FluentActions.Invoking(() => LunaLinkSerializer.Deserialize<TagDeltaMessage>([0xC0], LunaLinkFlags.None))
            .Should().Throw<InvalidDataException>();
        var nilItem = MessagePackSerializer.Serialize(new object?[] { new object?[] { null }, 0L, 1L, false });
        FluentActions.Invoking(() => LunaLinkSerializer.Deserialize<TagDeltaMessage>(nilItem, LunaLinkFlags.None))
            .Should().Throw<InvalidDataException>();
    }

    private static void Expect(Action action)
    {
        try { action(); }
        catch (Exception ex) when (ex is MessagePackSerializationException or InvalidDataException or ArgumentException
                                       or FormatException or OverflowException or InvalidOperationException or IndexOutOfRangeException
                                       or EndOfStreamException) { }
    }

    // B4: chaos through the fault injector (replaces the old IsChaosMode switch).
    private sealed class DropRandomSends(double probability, int maxDrops) : ILunaLinkFaultInjector
    {
        private readonly Random _random = new(11);
        public int Drops;
        public ValueTask<bool> BeforeSendAsync(LunaLinkConnection connection, LunaLinkFrame frame, CancellationToken ct)
        {
            lock (_random)
            {
                if (frame.MessageType != LunaLinkMessageType.TagDelta || Drops >= maxDrops || _random.NextDouble() >= probability)
                    return ValueTask.FromResult(true);
                Drops++;
                return ValueTask.FromResult(false);
            }
        }
    }

    [Fact]
    public async Task Chaos_DroppedConnectionsLoseNothing()
    {
        await using var master = await TestMaster.StartAsync();
        var chaos = new DropRandomSends(0.15, 6);
        await using var client = await TestClient.StartAsync(master.Port, "node-chaos2", faults: chaos);
        var tag = Guid.NewGuid();
        for (var i = 0; i < 50; i++) await client.SendAsync((tag, "T", i, LunaLinkDataType.Int32));

        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count >= 50, "values lost under chaos", 60_000);
        chaos.Drops.Should().BeGreaterThan(0);
        await Task.Delay(500);
        master.Callback.Points.Select(p => (int)p.Point.Value!).Should().Equal(Enumerable.Range(0, 50));
    }

    private sealed class FullDisk : ILunaLinkFaultInjector
    {
        public bool Full;
        public void BeforeOutboxWrite() { if (Full) throw new IOException("disk full"); }
    }

    [Fact]
    public async Task Chaos_AFullDiskFailsTheSendLoudly()
    {
        await using var master = await TestMaster.StartAsync();
        var disk = new FullDisk();
        await using var client = await TestClient.StartAsync(master.Port, "node-disk", faults: disk);
        disk.Full = true;
        await FluentActions.Awaiting(() => client.SendAsync((Guid.NewGuid(), "T", 1, LunaLinkDataType.Int32)))
            .Should().ThrowAsync<IOException>();
        disk.Full = false;
        await client.SendAsync((Guid.NewGuid(), "T", 2, LunaLinkDataType.Int32));
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 1, "value after recovery not delivered");
    }
}
