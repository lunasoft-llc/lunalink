using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using MessagePack;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

/// <summary>Regression tests for the findings of the 2.0 security review (docs/security-review-2.0.md).</summary>
public sealed class SecurityReviewTests
{
    private static byte[] Frame(LunaLinkMessageType type, byte[] payload, LunaLinkFlags flags)
    {
        var frame = new LunaLinkFrame { MagicBytes = LunaLinkFrame.Magic, Version = 1, MessageType = type, Flags = flags, SequenceNumber = 1, Payload = payload };
        var buf = new byte[frame.TotalSize];
        frame.WriteTo(buf);
        return buf;
    }

    private static byte[] PicklerBomb()
    {
        var bomb = new byte[13];
        bomb[0] = 0xC0; // 4-byte Diff
        BinaryPrimitives.WriteUInt32LittleEndian(bomb.AsSpan(1), 1_500_000_000);
        return bomb;
    }

    // H1
    [Fact]
    public void H1_PicklerLengthIsCheckedBeforeAllocating()
    {
        var before = GC.GetAllocatedBytesForCurrentThread();
        FluentActions.Invoking(() => LunaLinkSerializer.DecodePickler(PicklerBomb(), LunaLinkFrame.MaxPayloadSize))
            .Should().Throw<InvalidDataException>();
        (GC.GetAllocatedBytesForCurrentThread() - before).Should().BeLessThan(1_000_000);

        // Valid containers still decode.
        var raw = MessagePackSerializer.Serialize(Enumerable.Range(0, 400).ToArray());
        var packed = K4os.Compression.LZ4.LZ4Pickler.Pickle(raw);
        LunaLinkSerializer.DecodePickler(packed, LunaLinkFrame.MaxPayloadSize).Should().Equal(raw);
        LunaLinkSerializer.DecodePickler(K4os.Compression.LZ4.LZ4Pickler.Pickle(new byte[10]), 100).Should().Equal(new byte[10]);
    }

    [Fact]
    public async Task H1_CompressedFrameBeforeHelloClosesWithDecodeFailed()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        var stream = tcp.GetStream();
        await stream.WriteAsync(Frame(LunaLinkMessageType.Ping, PicklerBomb(), LunaLinkFlags.Compressed));
        var (type, payload) = await ProtocolErrorTests.ReadFrameAsync(stream);
        type.Should().Be(LunaLinkMessageType.Error);
        MessagePackSerializer.Deserialize<ErrorMessage>(payload).Code.Should().Be((int)LunaLinkErrorCode.DecodeFailed);
    }

    // M1
    [Fact]
    public async Task M1_LargeFrameBeforeHelloIsRefusedWithoutReadingIt()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        var header = Frame(LunaLinkMessageType.Hello, [], LunaLinkFlags.None)[..LunaLinkFrame.HeaderSize];
        BinaryPrimitives.WriteUInt32BigEndian(header.AsSpan(11), 1_000_000);
        await tcp.GetStream().WriteAsync(header);
        var (type, payload) = await ProtocolErrorTests.ReadFrameAsync(tcp.GetStream());
        type.Should().Be(LunaLinkMessageType.Error);
        MessagePackSerializer.Deserialize<ErrorMessage>(payload).Code.Should().Be((int)LunaLinkErrorCode.FrameTooLarge);
    }

    // M2
    [Fact]
    public async Task M2_SocketsStalledInTheTlsHandshakeCountAgainstThePreAuthLimit()
    {
        using var ca = SecurityTests.CreateCa();
        using var cert = SecurityTests.Issue(ca, "localhost", serverAuth: true);
        await using var master = await TestMaster.StartAsync(o =>
        {
            o.UseTls = true;
            o.Certificate = cert;
            o.MaxUnauthenticatedConnectionsPerIp = 5;
            o.HandshakeTimeoutSeconds = 30;
        });
        var sockets = new List<TcpClient>();
        try
        {
            for (var i = 0; i < 20; i++)
            {
                var s = new TcpClient();
                await s.ConnectAsync(IPAddress.Loopback, master.Port);
                sockets.Add(s);
            }
            await ServerIntegrationTests.WaitUntilAsync(() => master.Server.UnauthenticatedConnectionCount is > 0 and <= 5,
                $"pending count {master.Server.UnauthenticatedConnectionCount}");
            await Task.Delay(300);
            master.Server.UnauthenticatedConnectionCount.Should().BeLessThanOrEqualTo(5);
        }
        finally { foreach (var s in sockets) s.Dispose(); }
    }

    // H2
    [Fact]
    public async Task H2_AName_PatternCannotClaimATagIdAssignedToAnotherNode()
    {
        var foreign = Guid.NewGuid();
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-a", TokenHashes = [LunaLinkNodeRegistry.HashToken("ta")], OwnedTags = ["plant1/"] },
            new LunaLinkNodeEntry { NodeId = "node-b", TokenHashes = [LunaLinkNodeRegistry.HashToken("tb")], OwnedTags = [foreign.ToString()] }
        ]);
        await using var master = await TestMaster.StartAsync(o => { o.AuthMode = LunaLinkAuthMode.PerNode; o.UnauthorizedTagMode = LunaLinkUnauthorizedTagMode.Log; }, registry);
        await using var a = await TestNode.ConnectAsync(master.Port);
        (await a.HelloAsync("node-a", "ta")).Accepted.Should().BeTrue();

        var own = Guid.NewGuid();
        await a.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1,
            Deltas =
            [
                new TagDeltaItem { TagId = foreign.ToByteArray(), TagName = "plant1/x", ValueBytes = [1], Quality = 1 },
                new TagDeltaItem { TagId = own.ToByteArray(), TagName = "plant1/own", ValueBytes = [2], Quality = 1 }
            ]
        });
        (await a.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
        master.Callback.Points.Select(p => p.Point.TagId).Should().Equal(own);
        master.Callback.Unauthorized.Should().ContainSingle(u => u.TagId == foreign);
    }

    [Fact]
    public async Task H2_ATagIdBoundToOneNodeByNameCannotBeTakenByAnother()
    {
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-a", TokenHashes = [LunaLinkNodeRegistry.HashToken("ta")], OwnedTags = ["plant1/"] },
            new LunaLinkNodeEntry { NodeId = "node-c", TokenHashes = [LunaLinkNodeRegistry.HashToken("tc")], OwnedTags = ["plant2/"] }
        ]);
        await using var master = await TestMaster.StartAsync(o => o.AuthMode = LunaLinkAuthMode.PerNode, registry);
        var tag = Guid.NewGuid();
        await using var c = await TestNode.ConnectAsync(master.Port);
        (await c.HelloAsync("node-c", "tc")).Accepted.Should().BeTrue();
        await c.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1, Deltas = [new TagDeltaItem { TagId = tag.ToByteArray(), TagName = "plant2/y", ValueBytes = [1], Quality = 1 }]
        });
        (await c.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();

        await using var a = await TestNode.ConnectAsync(master.Port);
        (await a.HelloAsync("node-a", "ta")).Accepted.Should().BeTrue();
        await a.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1, Deltas = [new TagDeltaItem { TagId = tag.ToByteArray(), TagName = "plant1/y", ValueBytes = [2], Quality = 1 }]
        });
        (await a.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();

        master.Callback.Points.Should().ContainSingle().Which.NodeId.Should().Be("node-c");
        master.Tracker.GetTagOwner(tag).Should().Be("node-c");
        (await new LunaLinkSqliteInboxStore(master.Options.InboxPath).Also(s => s.InitializeAsync(default))
            .ClaimTagAsync(tag, "node-a", default)).Should().Be("node-c", "the binding is persisted");
    }

    [Fact]
    public async Task H2_EventsForTagsOfOtherNodesAreDropped()
    {
        var foreign = Guid.NewGuid();
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-a", TokenHashes = [LunaLinkNodeRegistry.HashToken("ta")], OwnedTags = ["plant1/"] },
            new LunaLinkNodeEntry { NodeId = "node-b", TokenHashes = [LunaLinkNodeRegistry.HashToken("tb")], OwnedTags = [foreign.ToString()] }
        ]);
        await using var master = await TestMaster.StartAsync(o => o.AuthMode = LunaLinkAuthMode.PerNode, registry);
        await using var a = await TestNode.ConnectAsync(master.Port);
        (await a.HelloAsync("node-a", "ta", "events-v1")).Accepted.Should().BeTrue();
        var forged = LunaLinkEvent.Create(900, "fake alarm", foreign).ToWire();
        var fine = LunaLinkEvent.Create(100, "own").ToWire();
        await a.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage { NodeSequence = 1, Events = [forged, fine] });
        (await a.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
        master.Callback.Events.Should().ContainSingle().Which.Event.Message.Should().Be("own");
    }

    // M3
    [Fact]
    public async Task M3_AnotherNodeCannotForgeAWriteResult()
    {
        await using var master = await TestMaster.StartAsync();
        await using var a = await TestNode.ConnectAsync(master.Port);
        (await a.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        await using var b = await TestNode.ConnectAsync(master.Port);
        (await b.HelloAsync("node-b", "test-token")).Accepted.Should().BeTrue();

        var write = master.Tracker.SendWriteCommandWithResultAsync("node-a", new TagWriteCmdMessage
        {
            TagId = Guid.NewGuid().ToByteArray(), ValueBytes = [1], DataType = (byte)LunaLinkDataType.Bool
        });
        var cmdFrame = await a.ReceiveAsync(LunaLinkMessageType.TagWriteCmd);
        var cmd = LunaLinkSerializer.Deserialize<TagWriteCmdMessage>(cmdFrame!.Value.Payload, cmdFrame.Value.Flags);

        await b.SendAsync(LunaLinkMessageType.TagWriteAck, new TagWriteAckMessage
        {
            SeqRef = cmd.SeqRef, CommandId = cmd.CommandId, Success = true, Status = LunaLinkWriteStatus.Succeeded
        });
        await Task.Delay(300);
        write.IsCompleted.Should().BeFalse("an ack from another node is ignored");
        await a.SendAsync(LunaLinkMessageType.TagWriteAck, new TagWriteAckMessage
        {
            SeqRef = cmd.SeqRef, CommandId = cmd.CommandId, Success = false, Status = LunaLinkWriteStatus.Failed
        });
        (await write).Status.Should().Be(LunaLinkWriteStatus.Failed);
    }

    // M4
    [Fact]
    public async Task M4_SubscriptionsAreLimitedToOwnAndReadableTags()
    {
        Guid tagA = Guid.NewGuid(), tagB = Guid.NewGuid();
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-a", TokenHashes = [LunaLinkNodeRegistry.HashToken("ta")], OwnedTags = [tagA.ToString()] },
            new LunaLinkNodeEntry { NodeId = "node-b", TokenHashes = [LunaLinkNodeRegistry.HashToken("tb")], OwnedTags = [tagB.ToString()] },
            new LunaLinkNodeEntry { NodeId = "node-c", TokenHashes = [LunaLinkNodeRegistry.HashToken("tc")], ReadableTags = ["node:node-a"] }
        ]);
        await using var master = await TestMaster.StartAsync(o => o.AuthMode = LunaLinkAuthMode.PerNode, registry);
        await using var a = await TestNode.ConnectAsync(master.Port);
        (await a.HelloAsync("node-a", "ta")).Accepted.Should().BeTrue();
        await a.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1, Deltas = [new TagDeltaItem { TagId = tagA.ToByteArray(), ValueBytes = [1], Quality = 1 }]
        });
        (await a.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();

        await using var b = await TestNode.ConnectAsync(master.Port);
        (await b.HelloAsync("node-b", "tb", "master-delta")).Accepted.Should().BeTrue();
        await b.SendAsync(LunaLinkMessageType.Subscribe, new SubscribeMessage { TagIds = [tagA.ToByteArray(), tagB.ToByteArray()] });
        await using var c = await TestNode.ConnectAsync(master.Port);
        (await c.HelloAsync("node-c", "tc", "master-delta")).Accepted.Should().BeTrue();
        await c.SendAsync(LunaLinkMessageType.Subscribe, new SubscribeMessage { TagIds = [tagA.ToByteArray(), tagB.ToByteArray()] });

        await ServerIntegrationTests.WaitUntilAsync(() => master.Tracker.GetNode("node-b")?.SubscribedTags?.Count == 1 &&
                                                          master.Tracker.GetNode("node-c")?.SubscribedTags?.Count == 1, "subscriptions not registered");
        master.Tracker.GetNode("node-b")!.SubscribedTags!.Keys.Should().Equal(tagB);
        master.Tracker.GetNode("node-c")!.SubscribedTags!.Keys.Should().Equal(tagA);
    }

    // M5
    private sealed class StalledStream : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => 0;
        public override long Position { get; set; }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            await Task.Delay(Timeout.Infinite, ct);
            return 0;
        }
        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default) =>
            await Task.Delay(Timeout.Infinite, ct);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    [Fact]
    public async Task M5_AStalledReaderGetsNoUnboundedQueueAndIsClosed()
    {
        var conn = new LunaLinkConnection(new StalledStream(), "stalled", NullLogger.Instance) { WriteTimeout = TimeSpan.FromMilliseconds(500) };
        conn.Start();
        var accepted = 0;
        for (var i = 0; i < 1000; i++)
            if (conn.TrySend(conn.BuildMessageFrame(LunaLinkMessageType.TagDelta, new TagDeltaMessage()))) accepted++;
        accepted.Should().BeLessThan(300, "forwarded data is dropped once the queue is half full");
        await ServerIntegrationTests.WaitUntilAsync(() => !conn.IsAlive, "stalled writer not closed");
        await conn.DisposeAsync();
    }

    // M7
    [Fact]
    public async Task M7_APinnedCertificateCannotBeSkippedWithTheTokenAlone()
    {
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-p", TokenHashes = [LunaLinkNodeRegistry.HashToken("tp")], CertificateThumbprint = new string('A', 64) }
        ]);
        await using var master = await TestMaster.StartAsync(o => o.AuthMode = LunaLinkAuthMode.PerNode, registry);
        await using var node = await TestNode.ConnectAsync(master.Port);
        var ack = await node.HelloAsync("node-p", "tp");
        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().StartWith("certificate-mismatch");
    }

    // M8
    [Fact]
    public async Task M8_CertificateModeWithoutACaDoesNotStart()
    {
        using var ca = SecurityTests.CreateCa();
        using var cert = SecurityTests.Issue(ca, "localhost", serverAuth: true);
        var options = new LunaLinkOptions
        {
            Port = ServerIntegrationTests.GetFreePort(), UseTls = true, Certificate = cert, AuthMode = LunaLinkAuthMode.Certificate,
            InboxPath = Path.Combine(TestPaths.NewDir(), "i.db")
        };
        using var server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Options.Create(options),
            new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance), new RecordingServerCallback());
        await server.StartAsync(default);
        await FluentActions.Awaiting(() => server.ExecuteTask!).Should().ThrowAsync<InvalidOperationException>();
        server.IsListening.Should().BeFalse();
    }

    // L3
    [Fact]
    public async Task L3_DisablingANodeEndsItsLiveSession()
    {
        var entry = new LunaLinkNodeEntry { NodeId = "node-r", TokenHashes = [LunaLinkNodeRegistry.HashToken("tr")] };
        var registry = new LunaLinkInMemoryNodeRegistry([entry]);
        await using var master = await TestMaster.StartAsync(o => { o.AuthMode = LunaLinkAuthMode.PerNode; o.HeartbeatIntervalSeconds = 1; }, registry);
        await using var client = await TestClient.StartAsync(master.Port, "node-r", o => o.AuthToken = "tr");
        registry.Upsert(entry with { Enabled = false });
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Disconnects.Any(d => d.NodeId == "node-r"), "session not closed", 10_000);
    }

    // L1, L2
    [Fact]
    public void L1_Ipv6AddressesAreGroupedByTheirSlash64()
    {
        LunaLinkPreAuthGuard.IpOf("[2001:db8:1:2::5]:1000").Should().Be(LunaLinkPreAuthGuard.IpOf("[2001:db8:1:2:ffff::9]:2000"));
        LunaLinkPreAuthGuard.IpOf("[2001:db8:1:3::5]:1000").Should().NotBe(LunaLinkPreAuthGuard.IpOf("[2001:db8:1:2::5]:1000"));
        LunaLinkPreAuthGuard.IpOf("[::ffff:10.0.0.1]:5").Should().Be("10.0.0.1");
        LunaLinkPreAuthGuard.IpOf("10.0.0.1:5").Should().Be("10.0.0.1");
    }

    [Fact]
    public async Task L2_InvalidNodeIdsAreRejected()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync(new string('x', 129), "test-token")).RejectReason.Should().StartWith("node-id-required");
        await using var node2 = await TestNode.ConnectAsync(master.Port);
        (await node2.HelloAsync("bad\nid", "test-token")).RejectReason.Should().StartWith("node-id-required");
    }

    // Found while testing the extensions: a master whose port was taken failed without any log line.
    [Fact]
    public async Task PortInUse_IsLoggedAsCritical()
    {
        using var blocker = new TcpListener(IPAddress.Any, 0);
        blocker.Start();
        var port = ((IPEndPoint)blocker.LocalEndpoint).Port;
        var logger = new CapturingLogger();
        var server = new LunaLinkServer(logger, Options.Create(new LunaLinkOptions
        {
            Port = port, AuthToken = "t", InboxPath = Path.Combine(TestPaths.NewDir(), "inbox.db")
        }), new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance), new RecordingServerCallback());
        await server.StartAsync(CancellationToken.None);
        await ServerIntegrationTests.WaitUntilAsync(() => logger.Critical.Count > 0, "no critical log", 5000);
        server.IsListening.Should().BeFalse();
        logger.Critical[0].Should().Contain($"Cannot listen on port {port}");
        server.Dispose();
    }

    private sealed class CapturingLogger : Microsoft.Extensions.Logging.ILogger<LunaLinkServer>
    {
        public List<string> Critical { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;
        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state,
            Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == Microsoft.Extensions.Logging.LogLevel.Critical) lock (Critical) Critical.Add(formatter(state, exception));
        }
    }

    // L6
    [Theory]
    [InlineData("node-x", "ta")]
    [InlineData("node-off", "toff")]
    [InlineData("node-a", "wrong")]
    public async Task L6_RejectionsDoNotRevealWhetherANodeExists(string nodeId, string token)
    {
        var registry = new LunaLinkInMemoryNodeRegistry(
        [
            new LunaLinkNodeEntry { NodeId = "node-a", TokenHashes = [LunaLinkNodeRegistry.HashToken("ta")] },
            new LunaLinkNodeEntry { NodeId = "node-off", TokenHashes = [LunaLinkNodeRegistry.HashToken("toff")], Enabled = false }
        ]);
        await using var master = await TestMaster.StartAsync(o => { o.AuthMode = LunaLinkAuthMode.PerNode; o.AuthToken = null; }, registry);
        await using var node = await TestNode.ConnectAsync(master.Port);
        var ack = await node.HelloAsync(nodeId, token);
        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().Be("invalid-credentials: Invalid credentials.");
    }

    [Fact]
    public void L6_NodeSuppliedTextIsSanitizedForLogs()
    {
        LunaLinkServer.LogText("ok name").Should().Be("ok name");
        LunaLinkServer.LogText("a\r\nFAKE log line\u2028x\u0007").Should().Be("a??FAKE log line?x?");
        LunaLinkServer.LogText(new string('y', 500)).Should().HaveLength(131).And.EndWith("...");
        LunaLinkServer.LogText(null).Should().BeEmpty();
    }
}

internal static class AlsoExtensions
{
    public static T Also<T>(this T value, Func<T, Task> action)
    {
        action(value).GetAwaiter().GetResult();
        return value;
    }
}
