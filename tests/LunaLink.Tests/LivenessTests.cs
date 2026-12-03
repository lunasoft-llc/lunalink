using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;

namespace LunaLink.Tests;

public sealed class LivenessTests
{
    // A3: a node that goes silent (cable pulled, half-open socket) is marked offline within the limit.
    [Fact]
    public async Task Master_MarksStalledNodeOfflineWithinTheHeartbeatLimit()
    {
        await using var master = await TestMaster.StartAsync(o => { o.HeartbeatIntervalSeconds = 1; o.HeartbeatMissLimit = 3; });
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        master.Tracker.GetNodeStatus("node-a")!.State.Should().Be(LunaLinkNodeConnectionState.Online);

        // The node now sends nothing at all, like a node whose cable was pulled.
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await ServerIntegrationTests.WaitUntilAsync(
            () => master.Tracker.GetNodeStatus("node-a")?.State == LunaLinkNodeConnectionState.Offline,
            "stalled node was not marked offline", 10_000);
        sw.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "limit is 1 s x 3 plus the monitor period");

        var status = master.Tracker.GetNodeStatus("node-a")!;
        status.LastDisconnectReason.Should().Be(LunaLinkDisconnectReason.HeartbeatTimeout);
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Disconnects.Any(), "no disconnect callback");
        master.Callback.Disconnects.Should().ContainSingle().Which.Should().Be(("node-a", LunaLinkDisconnectReason.HeartbeatTimeout));
        var error = await node.ReceiveAsync(LunaLinkMessageType.Error);
        LunaLinkSerializer.Deserialize<ErrorMessage>(error!.Value.Payload, error.Value.Flags).Code
            .Should().Be((int)LunaLinkErrorCode.HeartbeatTimeout);
    }

    [Fact]
    public async Task Master_KeepsNodeThatSendsHeartbeats()
    {
        await using var master = await TestMaster.StartAsync(o => { o.HeartbeatIntervalSeconds = 1; o.HeartbeatMissLimit = 2; });
        await using var client = await TestClient.StartAsync(master.Port, "node-hb");

        await Task.Delay(4000);

        client.Client.IsRegistered.Should().BeTrue("the client uses the interval from HelloAck");
        master.Tracker.GetNodeStatus("node-hb")!.State.Should().Be(LunaLinkNodeConnectionState.Online);
        master.Tracker.GetNodeStatus("node-hb")!.LastSeen.Should().BeCloseTo(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(2));
    }

    // A4: stopping the client reports Goodbye.
    [Fact]
    public async Task StoppingClient_IsReportedAsGoodbye()
    {
        await using var master = await TestMaster.StartAsync();
        var client = await TestClient.StartAsync(master.Port, "node-bye");
        client.Client.GrantedCapabilities.Goodbye.Should().BeTrue();

        await client.DisposeAsync();

        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Disconnects.Any(), "no disconnect callback");
        master.Callback.Disconnects.Should().ContainSingle().Which.Reason.Should().Be(LunaLinkDisconnectReason.Goodbye);
        master.Tracker.GetNodeStatus("node-bye")!.State.Should().Be(LunaLinkNodeConnectionState.Offline);
    }

    [Fact]
    public async Task AbruptClose_IsReportedAsConnectionLost_AndReplacementAsReplaced()
    {
        await using var master = await TestMaster.StartAsync();
        var first = await TestNode.ConnectAsync(master.Port);
        (await first.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        await using var second = await TestNode.ConnectAsync(master.Port);
        (await second.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Disconnects.Any(), "no replaced callback");
        master.Callback.Disconnects.Single().Reason.Should().Be(LunaLinkDisconnectReason.Replaced);
        await first.DisposeAsync();

        await second.DisposeAsync();
        await ServerIntegrationTests.WaitUntilAsync(() => master.Callback.Disconnects.Count >= 2, "no connection-lost callback");
        master.Callback.Disconnects.Last().Reason.Should().Be(LunaLinkDisconnectReason.ConnectionLost);
    }

    // A7: a node with a clock 1 hour off is reported within one heartbeat.
    [Fact]
    public async Task Master_ReportsClockSkewOnTheFirstHeartbeat()
    {
        await using var master = await TestMaster.StartAsync(o => o.MarkClockSkewedValuesUncertain = true);
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();

        await node.SendAsync(LunaLinkMessageType.Heartbeat, new HeartbeatMessage
        {
            TimestampMs = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds()
        });
        (await node.ReceiveAsync(LunaLinkMessageType.HeartbeatAck)).Should().NotBeNull();

        master.Callback.Skews.Should().ContainSingle().Which.Skew.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5));

        // While skewed, Good values are marked Uncertain.
        await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1,
            Deltas = [new TagDeltaItem { TagId = Guid.NewGuid().ToByteArray(), ValueBytes = [1], Quality = 1, DataType = 0, TimestampMs = 1 }]
        });
        (await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck)).Should().NotBeNull();
        master.Callback.Points.Single().Point.Quality.Should().Be(LunaLinkQuality.Uncertain);

        // Back in range: the skew is cleared.
        await node.SendAsync(LunaLinkMessageType.Heartbeat, new HeartbeatMessage { TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() });
        (await node.ReceiveAsync(LunaLinkMessageType.HeartbeatAck)).Should().NotBeNull();
        master.Tracker.GetNode("node-a")!.ClockSkew.Should().BeNull();
    }

    [Fact]
    public async Task Master_IgnoresNodesWithoutClock()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        await node.SendAsync(LunaLinkMessageType.Heartbeat, new HeartbeatMessage { TimestampMs = 0 });
        (await node.ReceiveAsync(LunaLinkMessageType.HeartbeatAck)).Should().NotBeNull();
        master.Callback.Skews.Should().BeEmpty();
    }
}

public sealed class ProtocolErrorTests
{
    // C1: unsupported version in Hello is rejected with SupportedVersions.
    [Fact]
    public async Task Hello_WithUnsupportedVersion_IsRejectedWithSupportedVersions()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        var stream = tcp.GetStream();
        var (payload, _) = LunaLinkSerializer.Serialize(new HelloMessage { NodeId = "node-a", AuthToken = "test-token" });
        await stream.WriteAsync(RawFrame(2, LunaLinkMessageType.Hello, payload));

        var frame = await ReadFrameAsync(stream);
        frame.Type.Should().Be(LunaLinkMessageType.HelloAck);
        var ack = MessagePack.MessagePackSerializer.Deserialize<HelloAckMessage>(frame.Payload);
        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().StartWith("unsupported-version");
        ack.SupportedVersions.Should().Equal(1);
    }

    [Fact]
    public async Task NonHelloFrame_WithUnsupportedVersion_GetsErrorAndClose()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        var (payload, _) = LunaLinkSerializer.Serialize(new PingMessage());
        await tcp.GetStream().WriteAsync(RawFrame(9, LunaLinkMessageType.Ping, payload));

        var frame = await ReadFrameAsync(tcp.GetStream());
        frame.Type.Should().Be(LunaLinkMessageType.Error);
        MessagePack.MessagePackSerializer.Deserialize<ErrorMessage>(frame.Payload).Code.Should().Be((int)LunaLinkErrorCode.UnsupportedVersion);
        (await tcp.GetStream().ReadAsync(new byte[1])).Should().Be(0, "the master closes after Error");
    }

    [Fact]
    public async Task BadMagic_GetsErrorBeforeClose()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        await tcp.GetStream().WriteAsync(new byte[17]);

        var frame = await ReadFrameAsync(tcp.GetStream());
        frame.Type.Should().Be(LunaLinkMessageType.Error);
        MessagePack.MessagePackSerializer.Deserialize<ErrorMessage>(frame.Payload).Code.Should().Be((int)LunaLinkErrorCode.BadMagic);
    }

    [Fact]
    public async Task OversizeFrame_GetsErrorBeforeClose()
    {
        await using var master = await TestMaster.StartAsync();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, master.Port);
        var header = RawFrame(1, LunaLinkMessageType.Ping, [])[..15];
        BinaryPrimitives.WriteUInt32BigEndian(header.AsSpan(11), 5 * 1024 * 1024);
        await tcp.GetStream().WriteAsync(header);

        var frame = await ReadFrameAsync(tcp.GetStream());
        MessagePack.MessagePackSerializer.Deserialize<ErrorMessage>(frame.Payload).Code.Should().Be((int)LunaLinkErrorCode.FrameTooLarge);
    }

    [Fact]
    public async Task FrameBeforeHello_GetsNotAuthenticatedAndClose()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        await node.SendAsync(LunaLinkMessageType.Heartbeat, new HeartbeatMessage());

        var error = await node.ReceiveAsync(LunaLinkMessageType.Error);
        LunaLinkSerializer.Deserialize<ErrorMessage>(error!.Value.Payload, error.Value.Flags).Code
            .Should().Be((int)LunaLinkErrorCode.NotAuthenticated);
        await node.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Hello_ReturnsSupportedVersions()
    {
        await using var master = await TestMaster.StartAsync();
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "test-token")).SupportedVersions.Should().Equal(1);
    }

    internal static byte[] RawFrame(byte version, LunaLinkMessageType type, byte[] payload)
    {
        var frame = new LunaLinkFrame
        {
            MagicBytes = LunaLinkFrame.Magic, Version = version, MessageType = type, Flags = LunaLinkFlags.None,
            SequenceNumber = 1, Payload = payload
        };
        var buf = new byte[frame.TotalSize];
        frame.WriteTo(buf);
        return buf;
    }

    internal static async Task<(LunaLinkMessageType Type, byte[] Payload)> ReadFrameAsync(Stream stream)
    {
        using var cts = new CancellationTokenSource(5000);
        var header = new byte[15];
        await stream.ReadExactlyAsync(header, cts.Token);
        var len = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(11));
        var rest = new byte[len + 2];
        await stream.ReadExactlyAsync(rest, cts.Token);
        return ((LunaLinkMessageType)header[5], rest[..(int)len]);
    }
}
