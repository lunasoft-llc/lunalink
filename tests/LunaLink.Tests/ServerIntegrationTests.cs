using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

[Collection("SCADA_DATA_DIR")]
public sealed class ServerIntegrationTests : IAsyncLifetime
{
    private const string Token = "test-token";
    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "lunalink-tests", Guid.NewGuid().ToString("N"));
    private readonly int _port = GetFreePort();
    private readonly FakeServerCallback _callback = new();
    private LunaLinkNodeTracker _tracker = null!;
    private LunaLinkServer _server = null!;

    public async Task InitializeAsync()
    {
        Directory.CreateDirectory(_dataDir);
        Environment.SetEnvironmentVariable("SCADA_DATA_DIR", _dataDir);
        _tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
        _server = new LunaLinkServer(
            NullLogger<LunaLinkServer>.Instance,
            Options.Create(new LunaLinkOptions { Port = _port, AuthToken = Token, HandshakeTimeoutSeconds = 2 }),
            _tracker,
            _callback);
        await _server.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => CanConnect(_port), "server did not start listening");
    }

    public async Task DisposeAsync()
    {
        await _server.StopAsync(CancellationToken.None);
        _server.Dispose();
        Environment.SetEnvironmentVariable("SCADA_DATA_DIR", null);
        try { Directory.Delete(_dataDir, true); } catch (IOException) { }
    }

    [Fact]
    public async Task Server_ReleasesConnectionWhenNodeDisconnects()
    {
        await using (var node = await TestNode.ConnectAsync(_port))
        {
            (await node.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();
            await WaitUntilAsync(() => _server.ActiveConnectionCount == 1, "connection was not tracked");
        }

        await WaitUntilAsync(() => _server.ActiveConnectionCount == 0,
            "the server must stop serving a connection once the node disconnects");
        _tracker.GetNode("node-a").Should().BeNull();
    }

    [Fact]
    public async Task Server_KeepsReconnectedNodeWhenStaleConnectionDropsLater()
    {
        var stale = await TestNode.ConnectAsync(_port);
        (await stale.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await using var fresh = await TestNode.ConnectAsync(_port);
        (await fresh.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await stale.DisposeAsync();
        await WaitUntilAsync(() => _server.ActiveConnectionCount == 1, "stale connection was not released");

        var node = _tracker.GetNode("node-a");
        node.Should().NotBeNull("the stale connection's disconnect must not remove the newer registration");
        node!.Connection.IsAlive.Should().BeTrue();
    }

    [Fact]
    public async Task Server_ClosesPreviousConnectionWhenNodeIdRegistersAgain()
    {
        await using var first = await TestNode.ConnectAsync(_port);
        (await first.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await using var second = await TestNode.ConnectAsync(_port);
        (await second.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await first.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        first.Connection.IsAlive.Should().BeFalse();
        second.Connection.IsAlive.Should().BeTrue();
    }

    [Fact]
    public async Task Server_IgnoresSnapshotRequestBeforeHello()
    {
        await using var intruder = await TestNode.ConnectAsync(_port);

        await intruder.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage());

        (await intruder.ReceiveAsync(LunaLinkMessageType.SnapshotResp, timeoutMs: 1000))
            .Should().BeNull("tag data must not be served to a peer that has not authenticated");
        _callback.SnapshotRequests.Should().Be(0);
    }

    [Fact]
    public async Task Server_RejectsWrongTokenAndClosesConnection()
    {
        await using var intruder = await TestNode.ConnectAsync(_port);

        var ack = await intruder.HelloAsync("node-x", "wrong-token");

        ack.Accepted.Should().BeFalse();
        await intruder.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        _tracker.GetNode("node-x").Should().BeNull();
    }

    [Fact]
    public async Task Server_ServesSnapshotAfterSuccessfulHello()
    {
        await using var node = await TestNode.ConnectAsync(_port);
        (await node.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await node.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage());

        (await node.ReceiveAsync(LunaLinkMessageType.SnapshotResp)).Should().NotBeNull();
    }

    [Fact]
    public async Task Server_DropsConnectionThatNeverSendsHello()
    {
        await using var idle = await TestNode.ConnectAsync(_port);

        await idle.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(6));
        await WaitUntilAsync(() => _server.ActiveConnectionCount == 0, "idle connection was not released");
    }

    [Fact]
    public async Task Server_KeepsAuthenticatedConnectionPastHandshakeTimeout()
    {
        await using var node = await TestNode.ConnectAsync(_port);
        (await node.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await Task.Delay(TimeSpan.FromSeconds(3));

        node.Connection.IsAlive.Should().BeTrue();
        _tracker.GetNode("node-a").Should().NotBeNull();
    }

    [Fact]
    public async Task HelloAck_AdvertisesNegotiationSupport()
    {
        await using var node = await TestNode.ConnectAsync(_port);

        var ack = await node.HelloAsync("node-a", Token);

        ack.Capabilities.Should().Equal(LunaLinkCapabilities.NegotiationV1);
    }

    [Fact]
    public async Task Snapshot_IsCompressedForNodeWithoutRestrictions()
    {
        _callback.SnapshotSize = 200;
        await using var node = await TestNode.ConnectAsync(_port);
        (await node.HelloAsync("node-a", Token)).Accepted.Should().BeTrue();

        await node.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage());
        var frames = await node.ReceiveAllAsync(LunaLinkMessageType.SnapshotResp);

        frames.Should().ContainSingle().Which.IsCompressed.Should().BeTrue();
    }

    [Fact]
    public async Task Snapshot_IsNeverCompressedWhenNodeRequestsNoCompression()
    {
        _callback.SnapshotSize = 200;
        await using var node = await TestNode.ConnectAsync(_port);
        var ack = await node.HelloAsync("node-a", Token, "tag-delta", LunaLinkCapabilities.NoCompression);
        ack.Accepted.Should().BeTrue();
        ack.Capabilities.Should().Contain([LunaLinkCapabilities.NegotiationV1, LunaLinkCapabilities.NoCompression]);

        await node.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage());
        var frames = await node.ReceiveAllAsync(LunaLinkMessageType.SnapshotResp);

        frames.Should().NotBeEmpty().And.OnlyContain(f => !f.IsCompressed);
        TagsIn(frames).Should().HaveCount(200);
    }

    [Fact]
    public async Task Snapshot_IsSplitToFitNodePayloadLimit()
    {
        _callback.SnapshotSize = 200;
        await using var node = await TestNode.ConnectAsync(_port);
        var ack = await node.HelloAsync("node-a", Token, LunaLinkCapabilities.NoCompression, "max-payload=1024");
        ack.Capabilities.Should().Contain("max-payload=1024");

        await node.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage());
        var frames = await node.ReceiveAllAsync(LunaLinkMessageType.SnapshotResp);

        frames.Should().HaveCountGreaterThan(1);
        frames.Should().OnlyContain(f => f.Payload.Length <= 1024);
        TagsIn(frames).Select(t => Convert.ToHexString(t.TagId)).Should().OnlyHaveUniqueItems().And.HaveCount(200);
    }

    [Theory]
    [InlineData("max-payload=100")]
    [InlineData("max-payload=abc")]
    [InlineData("max-payload=-1")]
    public async Task Hello_IsRejectedForInvalidPayloadLimit(string capability)
    {
        await using var node = await TestNode.ConnectAsync(_port);

        var ack = await node.HelloAsync("node-a", Token, capability);

        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().Contain("max-payload");
        await node.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task WriteCommand_LargerThanNodeLimit_IsNotSentAndReportsFailed()
    {
        await using var node = await TestNode.ConnectAsync(_port);
        (await node.HelloAsync("node-a", Token, "max-payload=1024")).Accepted.Should().BeTrue();

        var result = await _tracker.SendWriteCommandWithResultAsync("node-a", new TagWriteCmdMessage
        {
            TagId = Guid.NewGuid().ToByteArray(),
            ValueBytes = System.Security.Cryptography.RandomNumberGenerator.GetBytes(2000), // incompressible
            DataType = (byte)LunaLinkDataType.String
        });

        result.Status.Should().Be(LunaLinkWriteStatus.Failed);
        result.ErrorMessage.Should().Contain("1024");
        (await node.ReceiveAsync(LunaLinkMessageType.TagWriteCmd, timeoutMs: 500)).Should().BeNull();
    }

    [Fact]
    public async Task Broadcast_IsSplitToFitNodePayloadLimit()
    {
        await using var node = await TestNode.ConnectAsync(_port);
        (await node.HelloAsync("node-a", Token, LunaLinkCapabilities.NoCompression, "max-payload=600")).Accepted.Should().BeTrue();
        var items = Enumerable.Range(0, 60).Select(i => new TagDeltaItem
        {
            TagId = Guid.NewGuid().ToByteArray(),
            ValueBytes = [0, (byte)i],
            Quality = (byte)LunaLinkQuality.Good,
            TimestampMs = 1,
            DataType = (byte)LunaLinkDataType.Int16
        }).ToArray();
        await node.SendAsync(LunaLinkMessageType.Subscribe, new SubscribeMessage { TagIds = items.Select(i => i.TagId).ToArray() });
        await WaitUntilAsync(() => _tracker.GetNode("node-a")?.SubscribedTags?.Count == 60, "subscription was not registered");

        await _tracker.BroadcastTagDeltaAsync(new TagDeltaMessage { Deltas = items });
        var frames = await node.ReceiveAllAsync(LunaLinkMessageType.TagDelta);

        frames.Should().HaveCountGreaterThan(1).And.OnlyContain(f => f.Payload.Length <= 600 && !f.IsCompressed);
        frames.SelectMany(f => LunaLinkSerializer.Deserialize<TagDeltaMessage>(f.Payload, f.Flags).Deltas)
            .Should().HaveCount(60);
    }

    [Fact]
    public async Task StoppingClient_ClosesItsConnectionToTheMaster()
    {
        var options = Options.Create(new LunaLinkOptions
        {
            MasterHost = "127.0.0.1", Port = _port, NodeId = "node-client", NodeName = "Client", AuthToken = Token
        });
        var client = new LunaLinkClient(
            NullLogger<LunaLinkClient>.Instance, options, new FakeClientCallback(),
            new LunaLinkOutbox(options, NullLogger<LunaLinkOutbox>.Instance));
        await client.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => client.IsConnected && _tracker.GetNode("node-client") != null, "client did not register");

        await client.StopAsync(CancellationToken.None);
        client.Dispose();

        await WaitUntilAsync(() => _tracker.GetNode("node-client") == null,
            "the master must see the node disconnect once the client is stopped");
        await WaitUntilAsync(() => _server.ActiveConnectionCount == 0, "connection was not released");
    }

    private static List<TagDeltaItem> TagsIn(IEnumerable<LunaLinkFrame> frames) =>
        frames.SelectMany(f => LunaLinkSerializer.Deserialize<SnapshotRespMessage>(f.Payload, f.Flags).Tags).ToList();

    internal static int GetFreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static bool CanConnect(int port)
    {
        try
        {
            using var probe = new TcpClient();
            probe.Connect(IPAddress.Loopback, port);
            return true;
        }
        catch (SocketException) { return false; }
    }

    internal static async Task WaitUntilAsync(Func<bool> condition, string because, int timeoutMs = 5000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(because);
            await Task.Delay(20);
        }
    }
}

public sealed class ConnectionTests
{
    [Fact]
    public async Task SendAwaitingAck_FailsImmediatelyWhenPeerCloses()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
        var peer = await listener.AcceptTcpClientAsync();
        listener.Stop();

        await using var conn = new LunaLinkConnection(client.GetStream(), "peer", NullLogger.Instance);
        conn.Start();
        var (payload, _) = LunaLinkSerializer.Serialize(new PingMessage());
        var send = conn.SendAsync(conn.BuildFrame(LunaLinkMessageType.Ping, payload, LunaLinkFlags.RequiresAck));

        await Task.Delay(200);
        peer.Dispose();

        var sw = System.Diagnostics.Stopwatch.StartNew();
        await send.Invoking(t => t).Should().ThrowAsync<IOException>();
        sw.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(2), "waiters must not sit out the 3s ACK timeout");
    }
}

/// <summary>A minimal raw protocol client used to drive the server in tests.</summary>
internal sealed class TestNode : IAsyncDisposable
{
    private readonly TcpClient _tcp;
    private readonly Channel<LunaLinkFrame> _received = Channel.CreateUnbounded<LunaLinkFrame>();

    public LunaLinkConnection Connection { get; }

    private TestNode(TcpClient tcp)
    {
        _tcp = tcp;
        Connection = new LunaLinkConnection(tcp.GetStream(), "test-node", NullLogger.Instance);
        Connection.FrameReceived += frame => _received.Writer.WriteAsync(frame).AsTask();
        Connection.Start();
    }

    public static async Task<TestNode> ConnectAsync(int port)
    {
        var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, port);
        return new TestNode(tcp);
    }

    public async Task<HelloAckMessage> HelloAsync(string nodeId, string? token, params string[] capabilities)
    {
        await SendAsync(LunaLinkMessageType.Hello, new HelloMessage
        {
            NodeId = nodeId, NodeName = nodeId, AuthToken = token, Capabilities = capabilities
        });
        var frame = await ReceiveAsync(LunaLinkMessageType.HelloAck);
        return LunaLinkSerializer.Deserialize<HelloAckMessage>(frame!.Value.Payload, frame.Value.Flags);
    }

    public async Task SendAsync<T>(LunaLinkMessageType type, T message)
    {
        var (payload, flags) = LunaLinkSerializer.Serialize(message);
        await Connection.SendAsync(Connection.BuildFrame(type, payload, flags));
    }

    /// <summary>Returns the next frame of the given type, or null if none arrives in time.</summary>
    public async Task<LunaLinkFrame?> ReceiveAsync(LunaLinkMessageType type, int timeoutMs = 3000)
    {
        using var cts = new CancellationTokenSource(timeoutMs);
        try
        {
            while (true)
            {
                var frame = await _received.Reader.ReadAsync(cts.Token);
                if (frame.MessageType == type) return frame;
            }
        }
        catch (OperationCanceledException) { return null; }
    }

    /// <summary>Collects frames of the given type until none has arrived for <paramref name="idleMs"/>.</summary>
    public async Task<List<LunaLinkFrame>> ReceiveAllAsync(LunaLinkMessageType type, int idleMs = 1000)
    {
        var frames = new List<LunaLinkFrame>();
        while (await ReceiveAsync(type, idleMs) is { } frame)
            frames.Add(frame);
        return frames;
    }

    public async ValueTask DisposeAsync()
    {
        await Connection.DisposeAsync();
        _tcp.Dispose();
    }
}

internal sealed class FakeClientCallback : ILunaLinkClientCallback
{
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
        DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;

    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct) =>
        Task.FromResult(true);

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);
}

internal sealed class FakeServerCallback : ILunaLinkServerCallback
{
    public int SnapshotRequests;

    /// <summary>Number of tags returned by GetSnapshotAsync.</summary>
    public int SnapshotSize = 1;

    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) =>
        Task.CompletedTask;

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
        DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        Interlocked.Increment(ref SnapshotRequests);
        return Task.FromResult(Enumerable.Range(0, SnapshotSize)
            .Select(i => new LunaLinkTagSnapshot
            {
                TagId = Guid.NewGuid(),
                TagName = $"Line1.Sensor{i:D4}",
                Value = (short)i,
                DataType = LunaLinkDataType.Int16,
                Quality = LunaLinkQuality.Good,
                Timestamp = DateTimeOffset.UtcNow
            })
            .ToList());
    }
}
