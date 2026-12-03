using System.Diagnostics;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

public sealed class FeatureTests
{
    private static readonly Guid Tag = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");

    /// <summary>Writes <paramref name="count"/> one-value batches into a node outbox before the node starts.</summary>
    private static async Task PreloadOutboxAsync(string dir, int count, int firstValue = 0)
    {
        var options = Options.Create(new LunaLinkOptions());
        await using var outbox = new LunaLinkOutbox(options, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
        await outbox.InitializeAsync();
        for (var i = 0; i < count; i++)
        {
            await outbox.EnqueueBatchAsync([new TagDeltaItem
            {
                TagId = Tag.ToByteArray(),
                ValueBytes = LunaLinkValueEncoder.Encode(firstValue + i, LunaLinkDataType.Int32),
                Quality = 1,
                TimestampMs = 1_767_225_600_000 + i,
                DataType = (byte)LunaLinkDataType.Int32
            }]);
        }
    }

    private static async Task<double> MeasureBatchesPerSecondAsync(int window, int batches)
    {
        await using var master = await TestMaster.StartAsync();
        await using var proxy = new DelayProxy(master.Port, TimeSpan.FromMilliseconds(300)); // 600 ms round trip
        var dir = TestPaths.NewDir();
        await PreloadOutboxAsync(dir, batches);

        var sw = Stopwatch.StartNew();
        await using var client = await TestClient.StartAsync(proxy.Port, $"node-w{window}", o => o.DeliveryWindow = window, dir: dir);
        var registeredAt = sw.Elapsed;
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count >= batches,
            $"backlog of {batches} batches was not replayed", 120_000);
        var elapsed = sw.Elapsed - registeredAt;

        master.Callback.Points.Select(p => (int)p.Point.Value!).Should().Equal(Enumerable.Range(0, batches), "order must be kept");
        return batches / elapsed.TotalSeconds;
    }

    // C2: at least 10x faster backlog replay over a 600 ms link with window=16.
    [Fact]
    public async Task WindowedDelivery_IsAtLeastTenTimesFasterOverA600msLink()
    {
        var stopAndWait = await MeasureBatchesPerSecondAsync(1, 8);
        var windowed = await MeasureBatchesPerSecondAsync(16, 160);

        windowed.Should().BeGreaterThanOrEqualTo(stopAndWait * 10,
            $"stop-and-wait gave {stopAndWait:F2} batches/s and window=16 gave {windowed:F2} batches/s");
    }

    // C2: no loss or duplicates under random disconnects.
    [Fact]
    public async Task WindowedDelivery_LosesAndDuplicatesNothingUnderRandomDisconnects()
    {
        const int batches = 400;
        await using var master = await TestMaster.StartAsync();
        await using var proxy = new DelayProxy(master.Port, TimeSpan.FromMilliseconds(5));
        var dir = TestPaths.NewDir();
        await PreloadOutboxAsync(dir, batches);
        master.Callback.OnBatch = async (_, _, _) => await Task.Delay(2); // keep the replay running long enough to be cut

        await using var client = await TestClient.StartAsync(proxy.Port, "node-chaos", o => o.DeliveryWindow = 16, dir: dir);
        var random = new Random(42);
        for (var i = 0; i < 6 && master.Callback.Points.Count < batches; i++)
        {
            await Task.Delay(random.Next(100, 400));
            proxy.CutAll();
        }
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count >= batches, "backlog incomplete", 120_000);
        await Task.Delay(500);

        var values = master.Callback.Points.Select(p => (int)p.Point.Value!).ToList();
        values.Should().Equal(Enumerable.Range(0, batches), "every batch exactly once, in order");
        (await client.Outbox.GetPendingCountAsync()).Should().Be(0);
    }

    [Fact]
    public void Window_IsNegotiatedAsTheSmallerOfOfferAndMaximum()
    {
        LunaLinkCapabilities.TryNegotiate(["window=100"], false, false, 64, out var n, out var accepted, out _).Should().BeTrue();
        n.Window.Should().Be(64);
        accepted.Should().Contain("window=64");
        LunaLinkCapabilities.TryNegotiate(["window=0"], false, false, 64, out _, out _, out var error).Should().BeFalse();
        error.Should().Contain("window");
        LunaLinkCapabilities.TryNegotiate([], false, false, 64, out n, out accepted, out _);
        n.Window.Should().Be(1);
        accepted.Should().Equal("caps-v1");
    }

    // C3: portable container.
    [Fact]
    public void Lz4Block_RoundTripsAndMatchesTheTestVector()
    {
        var zeros = new byte[300];
        var packed = LunaLinkSerializer.EncodeLz4Block(zeros);
        Convert.ToHexString(packed[..2]).Should().Be("AC02", "ULEB128 of 300 is ac 02");
        LunaLinkSerializer.DecodeLz4Block(packed).Should().Equal(zeros);

        var random = new Random(1);
        var data = new byte[70_000];
        random.NextBytes(data.AsSpan(0, 1000));
        LunaLinkSerializer.DecodeLz4Block(LunaLinkSerializer.EncodeLz4Block(data)).Should().Equal(data);
    }

    [Fact]
    public void Lz4Block_RejectsWrongLength()
    {
        var packed = LunaLinkSerializer.EncodeLz4Block(new byte[300]);
        packed[0] = 0xAD; // announce 301
        FluentActions.Invoking(() => LunaLinkSerializer.DecodeLz4Block(packed)).Should().Throw<InvalidDataException>();
        FluentActions.Invoking(() => LunaLinkSerializer.DecodeLz4Block([0x80])).Should().Throw<InvalidDataException>();
    }

    [Fact]
    public async Task Lz4Block_IsUsedInBothDirectionsWhenNegotiated()
    {
        var callback = new RecordingServerCallback
        {
            Snapshot = Enumerable.Range(0, 300).Select(i => new LunaLinkTagSnapshot
            {
                TagId = Guid.NewGuid(), Value = i, DataType = LunaLinkDataType.Int32, Quality = LunaLinkQuality.Good, Timestamp = DateTimeOffset.UtcNow
            }).ToList()
        };
        await using var master = await TestMaster.StartAsync(callback: callback);
        await using var client = await TestClient.StartAsync(master.Port, "node-lz4");
        client.Client.GrantedCapabilities.Lz4Block.Should().BeTrue();

        await ServerIntegrationTests.WaitUntilAsync(() => client.Callback.Received.Count >= 300, "compressed snapshot not applied");
        var values = Enumerable.Range(0, 200).Select(i => (Guid.NewGuid(), $"T{i}", (object?)i, LunaLinkDataType.Int32)).ToArray();
        await client.SendAsync(values);
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count >= 200, "compressed batch not processed");
    }

    // C4: no-crc only on TLS.
    [Fact]
    public void NoCrc_IsGrantedOnlyOnTls()
    {
        LunaLinkCapabilities.TryNegotiate(["no-crc"], isTls: false, allowNoCrc: true, 64, out var plain, out var a1, out _);
        plain.NoCrc.Should().BeFalse();
        a1.Should().NotContain("no-crc");
        LunaLinkCapabilities.TryNegotiate(["no-crc"], isTls: true, allowNoCrc: true, 64, out var tls, out var a2, out _);
        tls.NoCrc.Should().BeTrue();
        a2.Should().Contain("no-crc");
    }

    [Fact]
    public async Task NoCrc_WorksEndToEndOverTls()
    {
        using var ca = SecurityTests.CreateCa();
        using var serverCert = SecurityTests.Issue(ca, "localhost", serverAuth: true);
        await using var master = await TestMaster.StartAsync(o => { o.UseTls = true; o.Certificate = serverCert; });
        await using var client = await TestClient.StartAsync(master.Port, "node-tls", o =>
        {
            o.UseTls = true;
            o.MasterHost = "localhost";
            o.PinnedServerCertificateSha256 = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(serverCert.RawData));
        });
        client.Client.GrantedCapabilities.NoCrc.Should().BeTrue();

        await client.SendAsync((Tag, "T", 7, LunaLinkDataType.Int32));
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 1, "value not delivered without CRC");
    }

    [Fact]
    public void NoCrc_FramesHaveAZeroCrcField()
    {
        var frame = new LunaLinkFrame { MagicBytes = LunaLinkFrame.Magic, Version = 1, MessageType = LunaLinkMessageType.Ping, Payload = [0x91, 0x01] };
        var buf = new byte[frame.TotalSize];
        frame.WriteTo(buf, writeCrc: false);
        buf[^2..].Should().Equal(0, 0);
    }

    // C4: master -> node TagDelta carries values of other nodes.
    [Fact]
    public async Task MasterDelta_ForwardsValuesOfOtherNodesToSubscribers()
    {
        var shared = Guid.NewGuid();
        await using var master = await TestMaster.StartAsync();
        var subscriberCallback = new RecordingClientCallback
        {
            Snapshot = [new LunaLinkTagSnapshot { TagId = shared, DataType = LunaLinkDataType.Int32, Quality = LunaLinkQuality.Good, Timestamp = DateTimeOffset.UtcNow }]
        };
        await using var subscriber = await TestClient.StartAsync(master.Port, "node-sub", callback: subscriberCallback);
        await ServerIntegrationTests.WaitUntilAsync(() => master.Tracker.GetNode("node-sub")?.SubscribedTags?.Count == 1, "no subscription");
        await using var publisher = await TestClient.StartAsync(master.Port, "node-pub");

        await publisher.SendAsync((shared, "Shared", 42, LunaLinkDataType.Int32));

        await ServerIntegrationTests.WaitUntilAsync(() => subscriberCallback.Received.Any(r => r.TagId == shared && Equals(r.Value, 42)),
            "subscriber did not receive the value of the other node");
        publisher.Callback.Received.Should().NotContain(r => r.TagId == shared, "a node never gets its own values back");
    }

    // C5: browse tags with metadata.
    [Fact]
    public async Task Browse_ReturnsAllTagsWithMetadataAcrossPages()
    {
        await using var master = await TestMaster.StartAsync();
        var callback = new RecordingClientCallback
        {
            Tags = Enumerable.Range(0, 1200).Select(i => new LunaLinkTagInventory(
                Guid.NewGuid().ToString(), $"Temp{i}", $"Temperature {i}", "°C", null, 1, "Float32", 0)
            {
                Path = $"Plant/Line{i % 3}/Temp{i}", RangeLow = -20, RangeHigh = 120, Writable = i % 2 == 0, Deadband = 0.5
            }).ToArray()
        };
        await using var client = await TestClient.StartAsync(master.Port, "node-browse", callback: callback);

        var all = await master.Tracker.BrowseAsync("node-browse", pageSize: 500);
        all.Should().HaveCount(1200);
        all[0].Unit.Should().Be("°C");
        all[0].RangeHigh.Should().Be(120);
        all[0].Path.Should().Be("Plant/Line0/Temp0");
        all[0].Writable.Should().BeTrue();

        var line1 = await master.Tracker.BrowseAsync("node-browse", "Plant/Line1/");
        line1.Should().HaveCount(400).And.OnlyContain(t => t.Path!.StartsWith("Plant/Line1/"));
    }

    [Fact]
    public void TagInventory_DecodesOneXInventoryWithoutMetadata()
    {
        // A 1.x node sends the 8-field layout.
        var old = MessagePack.MessagePackSerializer.Serialize(new object?[] { "id", "name", "desc", "unit", null, (byte)1, "Int32", 5L });
        var decoded = MessagePack.MessagePackSerializer.Deserialize<LunaLinkTagInventory>(old);
        decoded.Name.Should().Be("name");
        decoded.Path.Should().BeNull();
        decoded.Writable.Should().BeFalse();
    }

    // C6: an event raised during an outage reaches the master exactly once.
    [Fact]
    public async Task Events_RaisedDuringAnOutageArriveExactlyOnce()
    {
        var port = ServerIntegrationTests.GetFreePort();
        var inbox = Path.Combine(TestPaths.NewDir(), "inbox.db");
        var callback = new RecordingServerCallback();
        var master = await TestMaster.StartAsync(o => o.InboxPath = inbox, callback: callback, port: port);
        await using var client = await TestClient.StartAsync(port, "node-ev");
        client.Client.GrantedCapabilities.Events.Should().BeTrue();

        await master.DisposeAsync();
        await ServerIntegrationTests.WaitUntilAsync(() => !client.Client.IsConnected, "client did not notice the outage");
        var alarm = LunaLinkEvent.Create(800, "Pressure high", Tag, "alarm", requiresAck: true);
        await client.Client.SendEventAsync(alarm);
        await client.SendAsync((Tag, "P", 99, LunaLinkDataType.Int32));

        var callback2 = new RecordingServerCallback();
        await using var restarted = await TestMaster.StartAsync(o => o.InboxPath = inbox, callback: callback2, port: port);
        await ServerIntegrationTests.WaitUntilAsync(() => callback2.Events.Count >= 1 && callback2.Points.Count >= 1, "event not delivered", 20_000);
        await Task.Delay(1000);

        callback2.Events.Should().ContainSingle().Which.Event.Should().BeEquivalentTo(alarm,
            o => o.Using<DateTimeOffset>(c => c.Subject.Should().BeCloseTo(c.Expectation, TimeSpan.FromMilliseconds(1))).WhenTypeIs<DateTimeOffset>());

        // Operator acknowledgement goes back to the node.
        (await restarted.Tracker.SendEventAckAsync("node-ev", new LunaLinkEventAck(alarm.EventId, "operator", DateTimeOffset.UtcNow))).Should().BeTrue();
        await ServerIntegrationTests.WaitUntilAsync(() => client.Callback.EventAcks.Any(a => a.EventId == alarm.EventId), "event ack not received");
    }

    [Fact]
    public async Task Events_AreDeduplicatedByEventId()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token", "events-v1")).Capabilities.Should().Contain("events-v1");
        var ev = LunaLinkEvent.Create(500, "Door opened").ToWire();

        for (var seq = 1; seq <= 2; seq++)
        {
            await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage { NodeSequence = seq, Events = [ev] });
            (await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
        }
        master.Callback.Events.Should().ContainSingle();
    }

    // C7: arrays and blobs.
    [Fact]
    public async Task Arrays_AndBlobsRoundTripEndToEnd()
    {
        await using var master = await TestMaster.StartAsync();
        await using var client = await TestClient.StartAsync(master.Port, "node-arr");
        client.Client.GrantedCapabilities.Arrays.Should().BeTrue();
        Guid a = Guid.NewGuid(), b = Guid.NewGuid(), c = Guid.NewGuid(), d = Guid.NewGuid();

        await client.SendAsync(
            (a, "Spectrum", new[] { 1.5, -2.25, 3e10 }, LunaLinkDataType.Float64Array),
            (b, "Counts", new long[] { 1, -2, long.MaxValue }, LunaLinkDataType.Int64Array),
            (c, "Names", new[] { "x", "", "ü" }, LunaLinkDataType.StringArray),
            (d, "Image", new byte[] { 0, 1, 255 }, LunaLinkDataType.Blob));

        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Points.Count == 4, "arrays not delivered");
        var byId = master.Callback.Points.ToDictionary(p => p.Point.TagId, p => p.Point.Value);
        byId[a].Should().BeEquivalentTo(new[] { 1.5, -2.25, 3e10 });
        byId[b].Should().BeEquivalentTo(new long[] { 1, -2, long.MaxValue });
        byId[c].Should().BeEquivalentTo(new[] { "x", "", "ü" });
        byId[d].Should().BeEquivalentTo(new byte[] { 0, 1, 255 });
    }

    [Fact]
    public async Task Arrays_LargerThanTheLimitAreRejectedAtTheSource()
    {
        await using var master = await TestMaster.StartAsync();
        await using var client = await TestClient.StartAsync(master.Port, "node-big", o => o.MaxArrayValueBytes = 1000);
        await FluentActions.Awaiting(() => client.SendAsync((Tag, "Big", new byte[2000], LunaLinkDataType.Blob)))
            .Should().ThrowAsync<ArgumentException>();
    }

    // B2: batch callback.
    [Fact]
    public async Task BatchCallback_ReceivesNodeIdSequenceAndAllValues()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 7,
            Deltas = Enumerable.Range(0, 3).Select(i => new TagDeltaItem { TagId = Guid.NewGuid().ToByteArray(), ValueBytes = [(byte)i], DataType = 0, Quality = 1 }).ToArray()
        });
        (await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
        master.Callback.Points.Should().HaveCount(3).And.OnlyContain(p => p.NodeId == "node-a" && p.Sequence == 7);
    }

    private sealed class LegacyCallback : ILunaLinkServerCallback
    {
        public int Values;
        public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) => Task.CompletedTask;
#pragma warning disable CS0618
        public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
        {
            Interlocked.Increment(ref Values);
            return Task.CompletedTask;
        }
#pragma warning restore CS0618
        public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());
    }

    [Fact]
    public async Task BatchCallback_DefaultStillCallsThePerPointCallback()
    {
        var legacy = new LegacyCallback();
        var tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
        var port = ServerIntegrationTests.GetFreePort();
        var server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance,
            Options.Create(new LunaLinkOptions { Port = port, InboxPath = Path.Combine(TestPaths.NewDir(), "i.db") }), tracker, legacy);
        await server.StartAsync(default);
        try
        {
            await ServerIntegrationTests.WaitUntilAsync(() => server.IsListening, "not listening");
            await using var node = await TestNode.ConnectAsync(port);
            (await node.HelloAsync("node-a", null)).Accepted.Should().BeTrue();
            await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
            {
                NodeSequence = 1,
                Deltas = [new TagDeltaItem { TagId = Guid.NewGuid().ToByteArray(), ValueBytes = [1], DataType = 0, Quality = 1 }]
            });
            (await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
            legacy.Values.Should().Be(1);
        }
        finally { await server.StopAsync(default); }
    }
}
