using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace LunaLink.Bridge.Mqtt;

/// <summary>
/// Decorator for the application's <see cref="ILunaLinkServerCallback"/>: every call is forwarded to the wrapped
/// callback first, then mirrored to the MQTT broker. A broker problem never reaches the master or the application.
/// </summary>
public sealed class LunaLinkMqttBridge : ILunaLinkServerCallback, IAsyncDisposable
{
    private readonly ILunaLinkServerCallback _inner;
    private readonly LunaLinkNodeTracker _tracker;
    private readonly LunaLinkMqttBridgeOptions _options;
    private readonly ILogger _log;
    private readonly object _gate = new();
    private readonly ConcurrentDictionary<string, SparkplugEdgeSession> _sessions = new();
    private readonly ConcurrentDictionary<string, long> _bdSeqs = new();
    // The connection each edge session was last born for. The master also calls OnNodeHelloAsync on every heartbeat,
    // so only a new connection object means the node really reconnected and needs a new NBIRTH.
    private readonly ConcurrentDictionary<string, object> _bornFor = new();
    private JsonPublisher? _json;
    private bool _started;
    private bool _stopped;

    public LunaLinkMqttBridge(ILunaLinkServerCallback inner, LunaLinkNodeTracker tracker,
        IOptions<LunaLinkMqttBridgeOptions> options, ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(tracker);
        _inner = inner;
        _tracker = tracker;
        _options = options.Value;
        _options.Validate();
        _log = (ILogger?)loggerFactory?.CreateLogger<LunaLinkMqttBridge>() ?? NullLogger.Instance;
    }

    /// <summary>
    /// Connects to the broker and mirrors the nodes that are already connected. Called by
    /// <see cref="LunaLinkMqttBridgeHostedService"/>; call it yourself when you do not use dependency injection.
    /// </summary>
    public Task StartAsync(CancellationToken ct = default)
    {
        lock (_gate)
        {
            if (_started) return Task.CompletedTask;
            _started = true;
            _stopped = false;
            if (_options.Mode == LunaLinkMqttMode.Json)
                _json = new JsonPublisher(_tracker, _options, _log);
        }
        foreach (var node in _tracker.GetAllNodes().Where(n => n.Connection.IsAlive))
            NodeConnected(node.NodeId, false);
        return Task.CompletedTask;
    }

    /// <summary>Publishes NDEATH for every node (Sparkplug B) and closes the broker connections.</summary>
    public async Task StopAsync(CancellationToken ct = default)
    {
        JsonPublisher? json;
        lock (_gate)
        {
            if (!_started) return;
            _started = false;
            _stopped = true;
            json = _json;
            _json = null;
        }
        var sessions = _sessions.Values.ToArray();
        _sessions.Clear();
        await Task.WhenAll(sessions.Select(s => s.StopAsync(LunaLinkDisconnectReason.ServerStopping)));
        if (json != null) await json.DisposeAsync();
    }

    public ValueTask DisposeAsync() => new(StopAsync());

    private bool IsConnected(string nodeId) => _tracker.GetNode(nodeId)?.Connection.IsAlive == true;

    private void NodeConnected(string nodeId, bool rebirth)
    {
        if (_stopped || !_started) return;
        if (_options.Mode == LunaLinkMqttMode.Json)
        {
            _json?.NodeSeen(nodeId);
            return;
        }
        var created = false;
        var session = _sessions.GetOrAdd(nodeId, id =>
        {
            created = true;
            return new SparkplugEdgeSession(id, _tracker, _options, _log,
                () => _bdSeqs.AddOrUpdate(_options.EdgeNodeId(id), 0, (_, last) => (last + 1) & 0xFF));
        });
        var connection = (object?)_tracker.GetNode(nodeId)?.Connection;
        var reconnected = connection == null
            ? rebirth
            : !ReferenceEquals(_bornFor.GetValueOrDefault(nodeId), connection);
        if (connection != null) _bornFor[nodeId] = connection;
        // A node that reconnected to a live session needs a fresh NBIRTH with fresh metadata; a heartbeat does not.
        if (!created && rebirth && reconnected) session.RequestRebirth(true);
    }

    // ---- ILunaLinkServerCallback: forward first, then mirror ----

    public async Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        await _inner.OnNodeHelloAsync(nodeId, nodeName, remoteEndpoint, ct);
        Mirror(() => NodeConnected(nodeId, true));
    }

    public async Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
        await _inner.ProcessBatchAsync(nodeId, nodeSequence, points, ct);
        Mirror(() =>
        {
            if (!_started || points.Count == 0) return;
            if (_options.Mode == LunaLinkMqttMode.Json) { _json?.Enqueue(nodeId, points); return; }
            // A batch can arrive without a hello when the bridge started later; late batches of a node that
            // has gone must not resurrect its session.
            if (!_sessions.ContainsKey(nodeId) && IsConnected(nodeId)) NodeConnected(nodeId, false);
            if (_sessions.TryGetValue(nodeId, out var session)) session.EnqueueData(points);
        });
    }

    public async Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
    {
        await _inner.OnNodeDisconnectedAsync(nodeId, reason, ct);
        try
        {
            // The master also reports connections that were replaced by a newer one of the same node. If the
            // node is connected right now, this notification is stale and the node stays alive on the broker.
            if (!_started || IsConnected(nodeId)) return;
            if (_options.Mode == LunaLinkMqttMode.Json) { _json?.NodeGone(nodeId, reason); return; }
            if (_sessions.TryRemove(nodeId, out var session)) await session.StopAsync(reason);
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "MQTT bridge failed to handle the disconnect of node '{NodeId}'.", nodeId);
        }
    }

    private void Mirror(Action action)
    {
        try { action(); }
        catch (Exception ex) { _log.LogWarning(ex, "MQTT bridge failed to mirror a LunaLink callback."); }
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        _inner.GetSnapshotAsync(tagIds, ct);

    [Obsolete("Implement ProcessBatchAsync instead.")]
    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
#pragma warning disable CS0618
        return _inner.ProcessDataPointAsync(tagId, tagName, value, quality, timestamp, dataType);
#pragma warning restore CS0618
    }

    public Task OnNodeHeartbeatAsync(string nodeId, HeartbeatMessage heartbeat, CancellationToken ct) =>
        _inner.OnNodeHeartbeatAsync(nodeId, heartbeat, ct);

    public Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct) =>
        _inner.OnSequenceGapAsync(nodeId, expectedSequence, receivedSequence, ct);

    public Task ProcessHistoryBatchAsync(string nodeId, IReadOnlyList<LunaLinkTagSnapshot> samples, CancellationToken ct) =>
        _inner.ProcessHistoryBatchAsync(nodeId, samples, ct);

    public Task OnUnauthorizedTagAsync(string nodeId, Guid tagId, string? tagName, CancellationToken ct) =>
        _inner.OnUnauthorizedTagAsync(nodeId, tagId, tagName, ct);

    public Task OnClockSkewAsync(string nodeId, TimeSpan skew, CancellationToken ct) =>
        _inner.OnClockSkewAsync(nodeId, skew, ct);

    public Task ProcessEventsAsync(string nodeId, IReadOnlyList<LunaLinkEvent> events, CancellationToken ct) =>
        _inner.ProcessEventsAsync(nodeId, events, ct);
}
