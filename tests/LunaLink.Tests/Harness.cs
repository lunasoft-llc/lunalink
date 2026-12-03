using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Tests;

/// <summary>A master on a free port with a recording callback. Dispose to stop it.</summary>
internal sealed class TestMaster : IAsyncDisposable
{
    public LunaLinkServer Server { get; }
    public LunaLinkNodeTracker Tracker { get; }
    public RecordingServerCallback Callback { get; }
    public LunaLinkOptions Options { get; }
    public int Port => Options.Port;

    private TestMaster(LunaLinkOptions options, RecordingServerCallback callback, ILunaLinkNodeRegistry? registry, ILunaLinkInboxStore? store)
    {
        Options = options;
        Callback = callback;
        Tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
        Server = new LunaLinkServer(FileLogger<LunaLinkServer>.Create(), Microsoft.Extensions.Options.Options.Create(options),
            Tracker, callback, registry, store);
    }

    public static async Task<TestMaster> StartAsync(Action<LunaLinkOptions>? configure = null,
        ILunaLinkNodeRegistry? registry = null, ILunaLinkInboxStore? store = null, RecordingServerCallback? callback = null,
        int? port = null)
    {
        var options = new LunaLinkOptions
        {
            Port = port ?? ServerIntegrationTests.GetFreePort(),
            AuthToken = "test-token",
            HandshakeTimeoutSeconds = 2,
            InboxPath = Path.Combine(TestPaths.NewDir(), "inbox.db")
        };
        configure?.Invoke(options);
        var master = new TestMaster(options, callback ?? new RecordingServerCallback(), registry, store);
        await master.Server.StartAsync(CancellationToken.None);
        await ServerIntegrationTests.WaitUntilAsync(() => master.Server.IsListening, "server did not start");
        return master;
    }

    public async ValueTask DisposeAsync()
    {
        try { await Server.StopAsync(CancellationToken.None); } catch { }
        Server.Dispose();
    }
}

internal static class TestPaths
{
    public static string NewDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lunalink-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }
}

/// <summary>A real LunaLinkClient with its own outbox directory.</summary>
internal sealed class TestClient : IAsyncDisposable
{
    public LunaLinkClient Client { get; }
    public LunaLinkOutbox Outbox { get; }
    public RecordingClientCallback Callback { get; }
    public LunaLinkOptions Options { get; }
    private readonly string _dir;

    private TestClient(LunaLinkOptions options, RecordingClientCallback callback, string dir)
    {
        Options = options;
        Callback = callback;
        _dir = dir;
        var opts = Microsoft.Extensions.Options.Options.Create(options);
        Outbox = new LunaLinkOutbox(opts, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
        Client = new LunaLinkClient(FileLogger<LunaLinkClient>.Create(), opts, callback, Outbox);
    }

    public static async Task<TestClient> StartAsync(int port, string nodeId, Action<LunaLinkOptions>? configure = null,
        RecordingClientCallback? callback = null, string? dir = null, bool waitRegistered = true, ILunaLinkFaultInjector? faults = null)
    {
        dir ??= TestPaths.NewDir();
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
            CommandStatePath = Path.Combine(dir, "commands.db"),
            HistorySyncMode = LunaLinkHistorySyncMode.Full
        };
        configure?.Invoke(options);
        var client = new TestClient(options, callback ?? new RecordingClientCallback(), dir);
        if (faults != null) client.Client.FaultInjector = faults;
        await client.Client.StartAsync(CancellationToken.None);
        if (waitRegistered)
            await ServerIntegrationTests.WaitUntilAsync(() => client.Client.IsRegistered, $"{nodeId} did not register", 10_000);
        return client;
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

internal sealed class RecordingServerCallback : ILunaLinkServerCallback
{
    public readonly ConcurrentQueue<(string NodeId, long Sequence, LunaLinkDataPoint Point)> Points = new();
    public readonly ConcurrentQueue<(string NodeId, LunaLinkEvent Event)> Events = new();
    public readonly ConcurrentQueue<(string NodeId, LunaLinkDisconnectReason Reason)> Disconnects = new();
    public readonly ConcurrentQueue<(string NodeId, Guid TagId, string? Name)> Unauthorized = new();
    public readonly ConcurrentQueue<(string NodeId, TimeSpan Skew)> Skews = new();
    public readonly ConcurrentQueue<(string NodeId, long Expected, long Received)> Gaps = new();
    public List<LunaLinkTagSnapshot> Snapshot { get; set; } = [];
    public Func<string, long, IReadOnlyList<LunaLinkDataPoint>, Task>? OnBatch { get; set; }

    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) => Task.CompletedTask;

    public async Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
        if (OnBatch != null) await OnBatch(nodeId, nodeSequence, points);
        foreach (var p in points) Points.Enqueue((nodeId, nodeSequence, p));
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(Snapshot);

    public Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
    {
        Disconnects.Enqueue((nodeId, reason));
        return Task.CompletedTask;
    }

    public Task OnUnauthorizedTagAsync(string nodeId, Guid tagId, string? tagName, CancellationToken ct)
    {
        Unauthorized.Enqueue((nodeId, tagId, tagName));
        return Task.CompletedTask;
    }

    public Task OnClockSkewAsync(string nodeId, TimeSpan skew, CancellationToken ct)
    {
        Skews.Enqueue((nodeId, skew));
        return Task.CompletedTask;
    }

    public Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct)
    {
        Gaps.Enqueue((nodeId, expectedSequence, receivedSequence));
        return Task.CompletedTask;
    }

    public Task ProcessEventsAsync(string nodeId, IReadOnlyList<LunaLinkEvent> events, CancellationToken ct)
    {
        foreach (var e in events) Events.Enqueue((nodeId, e));
        return Task.CompletedTask;
    }
}

internal sealed class RecordingClientCallback : ILunaLinkClientCallback
{
    public readonly ConcurrentQueue<(Guid TagId, object? Value)> Received = new();
    public readonly ConcurrentQueue<LunaLinkEventAck> EventAcks = new();
    public int Writes;
    public List<LunaLinkTagSnapshot> Snapshot { get; set; } = [];
    public LunaLinkTagInventory[] Tags { get; set; } = [];

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(Snapshot);

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        Received.Enqueue((tagId, value));
        return Task.CompletedTask;
    }

    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct)
    {
        Interlocked.Increment(ref Writes);
        return Task.FromResult(true);
    }

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);

    public Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) => Task.FromResult(new LunaLinkInventory([], Tags));

    public Task OnEventAcknowledgedAsync(LunaLinkEventAck ack, CancellationToken ct)
    {
        EventAcks.Enqueue(ack);
        return Task.CompletedTask;
    }
}

/// <summary>A TCP proxy that delays every chunk in both directions and can cut all connections.</summary>
internal sealed class DelayProxy : IAsyncDisposable
{
    private readonly TcpListener _listener;
    private readonly int _target;
    private readonly TimeSpan _oneWayDelay;
    private readonly CancellationTokenSource _cts = new();
    private readonly ConcurrentDictionary<TcpClient, byte> _sockets = new();
    public int Port { get; }

    public DelayProxy(int targetPort, TimeSpan oneWayDelay)
    {
        _target = targetPort;
        _oneWayDelay = oneWayDelay;
        _listener = new TcpListener(IPAddress.Loopback, 0);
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
        // Preserve order: a single queue per direction, each chunk released after the delay.
        var queue = System.Threading.Channels.Channel.CreateUnbounded<(DateTime Due, byte[] Data)>();
        _ = Task.Run(async () =>
        {
            try
            {
                await foreach (var (due, data) in queue.Reader.ReadAllAsync(_cts.Token))
                {
                    var wait = due - DateTime.UtcNow;
                    if (wait > TimeSpan.Zero) await Task.Delay(wait, _cts.Token);
                    await to.GetStream().WriteAsync(data, _cts.Token);
                }
            }
            catch { Close(from, to); }
        });
        var buffer = new byte[65536];
        try
        {
            while (true)
            {
                var n = await from.GetStream().ReadAsync(buffer, _cts.Token);
                if (n == 0) break;
                await queue.Writer.WriteAsync((DateTime.UtcNow + _oneWayDelay, buffer[..n]), _cts.Token);
            }
        }
        catch { }
        queue.Writer.TryComplete();
        await Task.Delay(_oneWayDelay + TimeSpan.FromMilliseconds(50));
        Close(from, to);
    }

    private void Close(TcpClient a, TcpClient b)
    {
        foreach (var s in new[] { a, b })
        {
            _sockets.TryRemove(s, out _);
            try { s.Client.LingerState = new LingerOption(true, 0); s.Dispose(); } catch { }
        }
    }

    /// <summary>Drops every proxied connection abruptly.</summary>
    public void CutAll()
    {
        foreach (var s in _sockets.Keys)
        {
            _sockets.TryRemove(s, out _);
            try { s.Client.LingerState = new LingerOption(true, 0); s.Dispose(); } catch { }
        }
    }

    public ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _listener.Stop();
        CutAll();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Writes log lines to the file named by LUNALINK_TEST_LOG (debugging aid).</summary>
internal sealed class FileLogger<T> : Microsoft.Extensions.Logging.ILogger<T>
{
    private static readonly object Gate = new();
    public static Microsoft.Extensions.Logging.ILogger<T> Create()
    {
        var path = Environment.GetEnvironmentVariable("LUNALINK_TEST_LOG");
        return string.IsNullOrEmpty(path) ? NullLogger<T>.Instance : new FileLogger<T>(path);
    }
    private readonly string _path;
    private FileLogger(string path) => _path = path;
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;
    public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state,
        Exception? exception, Func<TState, Exception?, string> formatter)
    {
        lock (Gate)
            File.AppendAllText(_path, $"{DateTime.Now:HH:mm:ss.fff} {typeof(T).Name} {logLevel}: {formatter(state, exception)} {exception?.GetType().Name} {exception?.Message}\n");
    }
}
