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

    public async Task<HelloAckMessage> HelloAsync(string nodeId, string? token)
    {
        await SendAsync(LunaLinkMessageType.Hello, new HelloMessage { NodeId = nodeId, NodeName = nodeId, AuthToken = token });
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

    public async ValueTask DisposeAsync()
    {
        await Connection.DisposeAsync();
        _tcp.Dispose();
    }
}

internal sealed class FakeServerCallback : ILunaLinkServerCallback
{
    public int SnapshotRequests;

    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) =>
        Task.CompletedTask;

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
        DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        Interlocked.Increment(ref SnapshotRequests);
        return Task.FromResult(new List<LunaLinkTagSnapshot>
        {
            new() { TagId = Guid.NewGuid(), Value = (short)1, DataType = LunaLinkDataType.Int16, Timestamp = DateTimeOffset.UtcNow }
        });
    }
}
