namespace LunaLink.OpcUa;

/// <summary>
/// Decorator for the application's <see cref="ILunaLinkServerCallback"/>. Every call is forwarded to the wrapped
/// callback first; afterwards the OPC UA address space is updated. If the wrapped callback throws, the address
/// space is not updated (the library will deliver the batch again). A failure of the OPC UA update never reaches the library.
/// </summary>
public sealed class LunaLinkOpcUaCallback : ILunaLinkServerCallback
{
    private readonly ILunaLinkServerCallback _inner;
    private readonly LunaLinkOpcUaServer _server;

    public LunaLinkOpcUaCallback(ILunaLinkServerCallback inner, LunaLinkOpcUaServer server)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _server = server ?? throw new ArgumentNullException(nameof(server));
    }

    public async Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        await _inner.OnNodeHelloAsync(nodeId, nodeName, remoteEndpoint, ct);
        // The master also calls this on every heartbeat, with an empty name.
        Safe(() =>
        {
            _server.OnHello(nodeId, nodeName);
            _server.OnHeartbeat(nodeId);
        });
    }

    [Obsolete("Implement ProcessBatchAsync instead.")]
    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType) =>
#pragma warning disable CS0618
        _inner.ProcessDataPointAsync(tagId, tagName, value, quality, timestamp, dataType);
#pragma warning restore CS0618

    public async Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
        await _inner.ProcessBatchAsync(nodeId, nodeSequence, points, ct);
        Safe(() => _server.OnPoints(nodeId, points));
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        _inner.GetSnapshotAsync(tagIds, ct);

    public async Task OnNodeHeartbeatAsync(string nodeId, HeartbeatMessage heartbeat, CancellationToken ct)
    {
        await _inner.OnNodeHeartbeatAsync(nodeId, heartbeat, ct);
        Safe(() => _server.OnHeartbeat(nodeId));
    }

    public Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct) =>
        _inner.OnSequenceGapAsync(nodeId, expectedSequence, receivedSequence, ct);

    public Task ProcessHistoryBatchAsync(string nodeId, IReadOnlyList<LunaLinkTagSnapshot> samples, CancellationToken ct) =>
        _inner.ProcessHistoryBatchAsync(nodeId, samples, ct);

    public async Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
    {
        try { await _inner.OnNodeDisconnectedAsync(nodeId, reason, ct); }
        finally { Safe(() => _server.OnDisconnected(nodeId)); }
    }

    public Task OnUnauthorizedTagAsync(string nodeId, Guid tagId, string? tagName, CancellationToken ct) =>
        _inner.OnUnauthorizedTagAsync(nodeId, tagId, tagName, ct);

    public Task OnClockSkewAsync(string nodeId, TimeSpan skew, CancellationToken ct) =>
        _inner.OnClockSkewAsync(nodeId, skew, ct);

    public Task ProcessEventsAsync(string nodeId, IReadOnlyList<LunaLinkEvent> events, CancellationToken ct) =>
        _inner.ProcessEventsAsync(nodeId, events, ct);

    private static void Safe(Action action)
    {
        try { action(); }
        catch (Exception ex) { System.Diagnostics.Debug.WriteLine("LunaLink OPC UA update failed: " + ex); }
    }
}
