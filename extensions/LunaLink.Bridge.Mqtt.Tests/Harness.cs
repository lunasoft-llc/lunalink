using System.Buffers;
using Google.Protobuf;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Server;
using Org.Eclipse.Tahu.Protobuf;

namespace LunaLink.Bridge.Mqtt.Tests;

internal static class Wait
{
    private static readonly HashSet<int> UsedPorts = new();

    public static int FreePort()
    {
        lock (UsedPorts)
        {
            while (true)
            {
                var port = NextPort();
                if (UsedPorts.Add(port)) return port;
            }
        }
    }

    private static int NextPort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return port;
    }

    public static async Task UntilAsync(Func<bool> condition, string what, int timeoutMs = 10_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Timed out waiting for: {what}");
            await Task.Delay(20);
        }
    }
}

internal sealed record Received(string Topic, byte[] Bytes, DateTime At)
{
    public Payload Sparkplug => Payload.Parser.ParseFrom(Bytes);
    public string Text => System.Text.Encoding.UTF8.GetString(Bytes);
}

/// <summary>An in-process MQTT broker plus a client subscribed to everything.</summary>
internal sealed class TestBroker : IAsyncDisposable
{
    private readonly MqttServer _server;
    private readonly IMqttClient _spy;
    private static readonly MqttClientFactory ClientFactory = new();
    public int Port { get; }
    public ConcurrentQueue<Received> Messages { get; } = new();

    private TestBroker(MqttServer server, IMqttClient spy, int port)
    {
        _server = server;
        _spy = spy;
        Port = port;
    }

    public static async Task<TestBroker> StartAsync()
    {
        var port = Wait.FreePort();
        var server = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder().WithDefaultEndpoint().WithDefaultEndpointPort(port).Build());
        await server.StartAsync();
        var spy = ClientFactory.CreateMqttClient();
        var broker = new TestBroker(server, spy, port);
        spy.ApplicationMessageReceivedAsync += e =>
        {
            broker.Messages.Enqueue(new Received(e.ApplicationMessage.Topic, e.ApplicationMessage.Payload.ToArray(), DateTime.UtcNow));
            return Task.CompletedTask;
        };
        await spy.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", port).WithClientId("spy").Build());
        await spy.SubscribeAsync(ClientFactory.CreateSubscribeOptionsBuilder().WithTopicFilter("#").Build());
        return broker;
    }

    public Received[] Topic(string topic) => Messages.Where(m => m.Topic == topic).ToArray();

    public Task WaitForAsync(string topic, int count = 1, int timeoutMs = 10_000) =>
        Wait.UntilAsync(() => Messages.Count(m => m.Topic == topic) >= count, $"{count} message(s) on {topic}", timeoutMs);

    public async Task PublishAsync(string topic, byte[] payload, bool retain = false)
    {
        await _server.InjectApplicationMessage(new InjectedMqttApplicationMessage(
            new MqttApplicationMessageBuilder().WithTopic(topic).WithPayload(payload).WithRetainFlag(retain).Build())
        { SenderClientId = "test-host" });
    }

    public Task KickAsync(string clientId) => _server.DisconnectClientAsync(clientId, MQTTnet.Protocol.MqttDisconnectReasonCode.AdministrativeAction);

    public async ValueTask DisposeAsync()
    {
        try { await _spy.DisconnectAsync(); } catch { }
        _spy.Dispose();
        await _server.StopAsync();
        _server.Dispose();
    }
}

/// <summary>A LunaLink master with the bridge in front of a recording callback.</summary>
internal sealed class TestMaster : IAsyncDisposable
{
    public LunaLinkServer Server { get; }
    public LunaLinkNodeTracker Tracker { get; }
    public LunaLinkMqttBridge Bridge { get; }
    public RecordingServerCallback Inner { get; }
    public int Port { get; }

    private TestMaster(LunaLinkOptions options, LunaLinkMqttBridgeOptions bridgeOptions)
    {
        Port = options.Port;
        Inner = new RecordingServerCallback();
        Tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
        Bridge = new LunaLinkMqttBridge(Inner, Tracker, Options.Create(bridgeOptions), FileLoggerFactory.Create());
        Server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Options.Create(options), Tracker, Bridge);
    }

    public static async Task<TestMaster> StartAsync(LunaLinkMqttBridgeOptions bridgeOptions)
    {
        var options = new LunaLinkOptions
        {
            Port = Wait.FreePort(),
            AuthToken = "test-token",
            HandshakeTimeoutSeconds = 2,
            InboxPath = Path.Combine(NewDir(), "inbox.db")
        };
        var master = new TestMaster(options, bridgeOptions);
        await master.Bridge.StartAsync();
        await master.Server.StartAsync(CancellationToken.None);
        await Wait.UntilAsync(() => master.Server.IsListening, "master did not start");
        return master;
    }

    public static string NewDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lunalink-bridge-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    public async ValueTask DisposeAsync()
    {
        try { await Server.StopAsync(CancellationToken.None); } catch { }
        Server.Dispose();
        await Bridge.StopAsync();
    }
}

internal static class Bridges
{
    public static LunaLinkMqttBridgeOptions Sparkplug(TestBroker broker, Action<LunaLinkMqttBridgeOptions>? configure = null)
    {
        var o = new LunaLinkMqttBridgeOptions
        {
            Host = "127.0.0.1",
            Port = broker.Port,
            Mode = LunaLinkMqttMode.SparkplugB,
            GroupId = "Plant",
            ReconnectDelaySeconds = 1
        };
        configure?.Invoke(o);
        return o;
    }

    public static LunaLinkMqttBridgeOptions Json(TestBroker broker, Action<LunaLinkMqttBridgeOptions>? configure = null)
    {
        var o = new LunaLinkMqttBridgeOptions
        {
            Host = "127.0.0.1",
            Port = broker.Port,
            Mode = LunaLinkMqttMode.Json,
            ReconnectDelaySeconds = 1
        };
        configure?.Invoke(o);
        return o;
    }
}

internal sealed class RecordingServerCallback : ILunaLinkServerCallback
{
    public readonly ConcurrentQueue<(string NodeId, LunaLinkDataPoint Point)> Points = new();
    public readonly ConcurrentQueue<(string NodeId, LunaLinkDisconnectReason Reason)> Disconnects = new();
    public readonly ConcurrentQueue<string> Hellos = new();

    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        Hellos.Enqueue(nodeId);
        return Task.CompletedTask;
    }

    public Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
        foreach (var p in points) Points.Enqueue((nodeId, p));
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
    {
        Disconnects.Enqueue((nodeId, reason));
        return Task.CompletedTask;
    }
}

internal sealed class NodeCallback : ILunaLinkClientCallback
{
    public readonly ConcurrentQueue<(Guid TagId, string? Name, object? Value)> Writes = new();
    public LunaLinkTagInventory[] Tags { get; set; } = [];

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType) =>
        Task.CompletedTask;

    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct)
    {
        Writes.Enqueue((tagId, tagName, value));
        return Task.FromResult(true);
    }

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);

    public Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) => Task.FromResult(new LunaLinkInventory([], Tags));

    public Task OnEventAcknowledgedAsync(LunaLinkEventAck ack, CancellationToken ct) => Task.CompletedTask;
}

/// <summary>A real LunaLink node (client).</summary>
internal sealed class TestNode : IAsyncDisposable
{
    public LunaLinkClient Client { get; }
    public LunaLinkOutbox Outbox { get; }
    public NodeCallback Callback { get; }

    private TestNode(LunaLinkOptions options, NodeCallback callback)
    {
        Callback = callback;
        var dir = TestMaster.NewDir();
        var opts = Options.Create(options);
        options.CommandStatePath = Path.Combine(dir, "commands.db");
        Outbox = new LunaLinkOutbox(opts, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
        Client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance, opts, callback, Outbox);
    }

    public static async Task<TestNode> StartAsync(int port, string nodeId, NodeCallback callback)
    {
        var options = new LunaLinkOptions
        {
            MasterHost = "127.0.0.1",
            Port = port,
            NodeId = nodeId,
            NodeName = nodeId,
            AuthToken = "test-token",
            ReconnectDelaySeconds = 1,
            AckTimeoutSeconds = 3,
            MaxRetryDelaySeconds = 1,
            HistorySyncMode = LunaLinkHistorySyncMode.Full
        };
        var node = new TestNode(options, callback);
        await node.Client.StartAsync(CancellationToken.None);
        await Wait.UntilAsync(() => node.Client.IsRegistered, $"{nodeId} did not register");
        return node;
    }

    public Task SendAsync(params (Guid id, string name, object? value, LunaLinkDataType type)[] values) =>
        Client.SendTagDeltaAsync(values.Select(v => (v.id, (string?)v.name, v.value, LunaLinkQuality.Good, DateTimeOffset.UtcNow, v.type)));

    public async ValueTask DisposeAsync()
    {
        try { await Client.StopAsync(CancellationToken.None); } catch { }
        Client.Dispose();
        await Outbox.DisposeAsync();
    }
}

/// <summary>A TCP forwarder that can cut every connection abruptly (a pulled network cable).</summary>
internal sealed class CableProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly int _target;
    private readonly CancellationTokenSource _cts = new();
    private readonly ConcurrentDictionary<TcpClient, byte> _sockets = new();
    public int Port { get; }

    public CableProxy(int targetPort)
    {
        _target = targetPort;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = AcceptLoop();
    }

    private async Task AcceptLoop()
    {
        try
        {
            while (!_cts.IsCancellationRequested)
            {
                var inbound = await _listener.AcceptTcpClientAsync(_cts.Token);
                var outbound = new TcpClient();
                await outbound.ConnectAsync(IPAddress.Loopback, _target);
                _sockets[inbound] = 0;
                _sockets[outbound] = 0;
                _ = Pump(inbound, outbound);
                _ = Pump(outbound, inbound);
            }
        }
        catch { }
    }

    private async Task Pump(TcpClient from, TcpClient to)
    {
        var buffer = new byte[65536];
        try
        {
            while (true)
            {
                var n = await from.GetStream().ReadAsync(buffer, _cts.Token);
                if (n == 0) break;
                await to.GetStream().WriteAsync(buffer.AsMemory(0, n), _cts.Token);
            }
        }
        catch { }
        Close(from);
        Close(to);
    }

    private void Close(TcpClient c)
    {
        _sockets.TryRemove(c, out _);
        try { c.Client.LingerState = new LingerOption(true, 0); c.Dispose(); } catch { }
    }

    public void CutAll()
    {
        foreach (var s in _sockets.Keys) Close(s);
    }

    public ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _listener.Stop();
        CutAll();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Writes bridge log lines to the file named by LUNALINK_BRIDGE_TEST_LOG (debugging aid).</summary>
internal sealed class FileLoggerFactory : Microsoft.Extensions.Logging.ILoggerFactory
{
    private static readonly object Gate = new();
    public static Microsoft.Extensions.Logging.ILoggerFactory? Create() =>
        Environment.GetEnvironmentVariable("LUNALINK_BRIDGE_TEST_LOG") is { Length: > 0 } p ? new FileLoggerFactory(p) : null;
    private readonly string _path;
    private FileLoggerFactory(string path) => _path = path;
    public void AddProvider(Microsoft.Extensions.Logging.ILoggerProvider provider) { }
    public Microsoft.Extensions.Logging.ILogger CreateLogger(string categoryName) => new L(_path);
    public void Dispose() { }
    private sealed class L(string path) : Microsoft.Extensions.Logging.ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;
        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId,
            TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (Gate) File.AppendAllText(path, $"{DateTime.Now:HH:mm:ss.fff} {logLevel}: {formatter(state, exception)} {exception?.Message}\n");
        }
    }
}
