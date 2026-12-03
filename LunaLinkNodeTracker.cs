using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace LunaLink;

/// <summary>Last known state of a node (spec section 6.6), kept after it disconnects.</summary>
public sealed record LunaLinkNodeStatus(
    string NodeId,
    string NodeName,
    LunaLinkNodeConnectionState State,
    DateTimeOffset LastSeen,
    LunaLinkDisconnectReason? LastDisconnectReason);

/// <summary>
/// Tracks all active LunaLink node connections on the Master side.
/// Thread-safe. Provides broadcast and unicast send operations.
/// </summary>
public sealed class LunaLinkNodeTracker
{
    private readonly ConcurrentDictionary<string, NodeState> _nodes = new();
    private readonly ConcurrentDictionary<string, LunaLinkNodeStatus> _status = new();
    private readonly ConcurrentDictionary<Guid, string> _tagOwners = new();

    /// <summary>Most tags one browse may collect, so a node cannot make the master accumulate without limit.</summary>
    public const int MaxBrowseItems = 200_000;

    internal void SetEntry(string nodeId, LunaLinkConnection connection, LunaLinkNodeEntry? entry)
    {
        if (_nodes.TryGetValue(nodeId, out var state) && ReferenceEquals(state.Connection, connection))
            _nodes.TryUpdate(nodeId, state with { Entry = entry }, state);
    }
    private readonly ConcurrentDictionary<string, TaskCompletionSource<BrowseRespMessage>> _pendingBrowse = new();
    private readonly ILogger<LunaLinkNodeTracker> _logger;

    public LunaLinkNodeTracker(ILogger<LunaLinkNodeTracker> logger)
    {
        _logger = logger;
        LunaLinkTelemetry.Register(this);
    }

    public void RegisterConnection(string nodeId, string nodeName, LunaLinkConnection conn) =>
        RegisterConnection(nodeId, nodeName, conn, null);

    internal void RegisterConnection(string nodeId, string nodeName, LunaLinkConnection conn, LunaLinkNodeEntry? entry)
    {
        NodeState? replaced = null;
        _nodes.AddOrUpdate(nodeId,
            _ => NewState(nodeId, nodeName, conn, entry),
            (_, existing) =>
            {
                replaced = existing;
                return NewState(nodeId, nodeName, conn, entry);
            });
        _status[nodeId] = new LunaLinkNodeStatus(nodeId, nodeName, LunaLinkNodeConnectionState.Online, DateTimeOffset.UtcNow, null);

        // A node may reconnect before its previous socket is detected as dead, or a second
        // process may be configured with the same NodeId. The newest connection wins; the
        // previous one is closed so it cannot keep sending data under the same identity.
        if (replaced != null && !ReferenceEquals(replaced.Connection, conn))
        {
            _logger.LogWarning(
                "LunaLinkNodeTracker: Node '{NodeId}' registered again from {NewRemote}; closing previous connection from {OldRemote}.",
                nodeId, conn.RemoteEndpoint, replaced.Connection.RemoteEndpoint);
            replaced.Connection.SetCloseReason(LunaLinkDisconnectReason.Replaced);
            _ = replaced.Connection.DisposeAsync().AsTask();
        }

        _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' registered. Total: {Count}", nodeId, _nodes.Count);
    }

    private static NodeState NewState(string nodeId, string nodeName, LunaLinkConnection conn, LunaLinkNodeEntry? entry) =>
        new(nodeId, nodeName, conn, DateTimeOffset.UtcNow, SubscribedTags: new ConcurrentDictionary<Guid, bool>()) { Entry = entry };

    public void RegisterConnection(string nodeId, LunaLinkConnection conn) =>
        RegisterConnection(nodeId, string.Empty, conn);

    public void RegisterSubscriptions(string nodeId, IEnumerable<Guid> tagIds)
    {
        if (_nodes.TryGetValue(nodeId, out var state) && state.SubscribedTags != null)
        {
            state.SubscribedTags.Clear();
            foreach (var id in tagIds)
            {
                state.SubscribedTags[id] = true;
            }
            _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' registered {Count} subscriptions.", nodeId, state.SubscribedTags.Count);
        }
    }

    public void RemoveConnection(string nodeId)
    {
        _nodes.TryRemove(nodeId, out _);
        MarkOffline(nodeId, LunaLinkDisconnectReason.ConnectionLost);
        _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' removed. Total: {Count}", nodeId, _nodes.Count);
    }

    /// <summary>
    /// Removes the node only while it is still registered to <paramref name="conn"/>.
    /// A late disconnect from a superseded connection must not remove the node's newer registration.
    /// </summary>
    public bool RemoveConnection(string nodeId, LunaLinkConnection conn)
    {
        while (_nodes.TryGetValue(nodeId, out var state))
        {
            if (!ReferenceEquals(state.Connection, conn)) return false;
            if (_nodes.TryRemove(KeyValuePair.Create(nodeId, state)))
            {
                MarkOffline(nodeId, conn.CloseReason ?? LunaLinkDisconnectReason.ConnectionLost, conn.LastReceivedAt);
                _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' removed. Total: {Count}", nodeId, _nodes.Count);
                return true;
            }
            // The state was replaced concurrently (e.g. heartbeat update); re-check.
        }
        return false;
    }

    private void MarkOffline(string nodeId, LunaLinkDisconnectReason reason, DateTimeOffset? lastSeen = null)
    {
        _status.AddOrUpdate(nodeId,
            id => new LunaLinkNodeStatus(id, "", LunaLinkNodeConnectionState.Offline, lastSeen ?? DateTimeOffset.UtcNow, reason),
            (_, s) => s with
            {
                State = LunaLinkNodeConnectionState.Offline,
                LastSeen = lastSeen ?? s.LastSeen,
                LastDisconnectReason = reason
            });
    }

    /// <summary>State of a node seen since the master started, or null if never seen.</summary>
    /// <summary>The node a TagId is bound to under name-based ownership (spec section 11.2), if known.</summary>
    public string? GetTagOwner(Guid tagId) => _tagOwners.TryGetValue(tagId, out var owner) ? owner : null;

    internal void RecordTagOwner(Guid tagId, string nodeId) => _tagOwners[tagId] = nodeId;

    public LunaLinkNodeStatus? GetNodeStatus(string nodeId)
    {
        if (!_status.TryGetValue(nodeId, out var s)) return null;
        if (s.State == LunaLinkNodeConnectionState.Online && _nodes.TryGetValue(nodeId, out var n))
            return s with { LastSeen = n.Connection.LastReceivedAt };
        return s;
    }

    /// <summary>States of every node seen since the master started.</summary>
    public IReadOnlyList<LunaLinkNodeStatus> GetAllNodeStatuses() =>
        _status.Keys.Select(GetNodeStatus).OfType<LunaLinkNodeStatus>().ToList();

    public void UpdateHeartbeat(string nodeId, HeartbeatMessage hb)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
        {
            // TryUpdate: a stale connection's update must not overwrite a newer registration.
            _nodes.TryUpdate(nodeId, state with
            {
                LastHeartbeat = DateTimeOffset.UtcNow,
                CpuPercent = hb.CpuPercent,
                ConnectedDeviceCount = hb.ConnectedDeviceCount,
                AvailableMemoryBytes = hb.AvailableMemoryBytes,
                PendingOutboxBatches = hb.PendingOutboxBatches,
                PendingOutboxTagValues = hb.PendingOutboxTagValues,
                PendingOutboxBytes = hb.PendingOutboxBytes,
                OldestOutboxAgeSeconds = hb.OldestOutboxAgeSeconds,
                LastSuccessfulSyncMs = hb.LastSuccessfulSyncMs,
                ConnectedAtMs = hb.ConnectedAtMs,
                ReconnectCount = hb.ReconnectCount,
                Devices = hb.Devices,
                Tags = hb.Tags
            }, state);
        }
    }

    internal void SetClockSkew(string nodeId, TimeSpan? skew)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
            _nodes.TryUpdate(nodeId, state with { ClockSkew = skew }, state);
    }

    public IReadOnlyList<NodeState> GetAllNodes() => _nodes.Values.ToList();

    public NodeState? GetNode(string nodeId)
        => _nodes.TryGetValue(nodeId, out var s) ? s : null;

    public void RecordSequenceGap(string nodeId, long expected, long received)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
            // TryUpdate: a stale connection's update must not overwrite a newer registration.
            _nodes.TryUpdate(nodeId, state with
            {
                SequenceGapCount = state.SequenceGapCount + 1,
                LastExpectedSequence = expected,
                LastReceivedSequence = received
            }, state);
    }

    public void ResolveSequenceGap(string nodeId)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
            // TryUpdate: a stale connection's update must not overwrite a newer registration.
            _nodes.TryUpdate(nodeId, state with
            {
                SequenceGapCount = 0,
                LastExpectedSequence = null,
                LastReceivedSequence = null
            }, state);
    }

    private readonly ConcurrentDictionary<uint, PendingWrite> _pendingWrites = new();

    private sealed record PendingWrite(string NodeId, string? CommandId, TaskCompletionSource<TagWriteAckMessage> Completion);

    /// <summary>
    /// Sends a write command to a specific node and waits for the write acknowledgement.
    /// Returns true if the node confirmed success, false if it rejected the write.
    /// </summary>
    public async Task<bool> SendWriteCommandAsync(string nodeId, TagWriteCmdMessage cmd, CancellationToken ct = default)
        => (await SendWriteCommandWithResultAsync(nodeId, cmd, ct)).Success;

    public Task<TagWriteAckMessage> QueryWriteResultAsync(string nodeId, string commandId, CancellationToken ct = default)
        => SendWriteCommandWithResultAsync(nodeId, new TagWriteCmdMessage
        {
            CommandId = commandId, QueryOnly = true, TagId = new byte[16]
        }, ct);

    private int _writeSequence;

    public async Task<TagWriteAckMessage> SendWriteCommandWithResultAsync(string nodeId, TagWriteCmdMessage cmd, CancellationToken ct = default)
    {
        using var activity = LunaLinkTelemetry.ActivitySource.StartActivity("lunalink.write", ActivityKind.Client);
        activity?.SetTag("lunalink.node_id", nodeId);
        var result = await SendWriteCoreAsync(nodeId, cmd, ct);
        activity?.SetTag("lunalink.write.status", result.Status.ToString());
        if (!cmd.QueryOnly)
            LunaLinkTelemetry.WriteResults.Add(1, new KeyValuePair<string, object?>("status", result.Status.ToString()));
        return result;
    }

    private async Task<TagWriteAckMessage> SendWriteCoreAsync(string nodeId, TagWriteCmdMessage cmd, CancellationToken ct)
    {
        cmd.CommandId ??= Guid.NewGuid().ToString("N");
        if (!cmd.QueryOnly && cmd.ExpiresAtMs == 0)
            cmd.ExpiresAtMs = DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds();
        cmd.SeqRef = unchecked((uint)Interlocked.Increment(ref _writeSequence));
        if (!_nodes.TryGetValue(nodeId, out var state) || !state.Connection.IsAlive)
        {
            _logger.LogWarning("LunaLinkNodeTracker: Cannot send write to node '{NodeId}': not connected.", nodeId);
            return new TagWriteAckMessage { CommandId = cmd.CommandId, Status = LunaLinkWriteStatus.Unknown };
        }

        // Spec section 11.2: a tag that is not writable is refused without reaching the node.
        if (!cmd.QueryOnly && state.Entry != null)
        {
            var tagId = cmd.TagId is { Length: 16 } ? new Guid(cmd.TagId) : Guid.Empty;
            // A name pattern only counts if the TagId is not bound to another node (spec section 11.2).
            var owner = GetTagOwner(tagId);
            if (!LunaLinkNodeRegistry.Covers(state.Entry.WritableTags, tagId, cmd.TagName, whenEmpty: false) ||
                (owner != null && owner != nodeId))
            {
                _logger.LogWarning("LunaLinkNodeTracker: Write to tag {TagId} ({TagName}) of node '{NodeId}' refused: tag is not writable.",
                    tagId, cmd.TagName, nodeId);
                return new TagWriteAckMessage
                {
                    SeqRef = cmd.SeqRef,
                    CommandId = cmd.CommandId,
                    Status = LunaLinkWriteStatus.Failed,
                    ErrorMessage = "tag-not-writable"
                };
            }
        }

        var tcs = new TaskCompletionSource<TagWriteAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingWrites[cmd.SeqRef] = new PendingWrite(nodeId, cmd.CommandId, tcs);

        try
        {
            var frame = state.Connection.BuildMessageFrame(LunaLinkMessageType.TagWriteCmd, cmd);
            try
            {
                await state.Connection.SendAsync(frame, ct);
            }
            catch (LunaLinkPayloadTooLargeException ex)
            {
                // Never sent, so the write certainly did not happen.
                _logger.LogWarning("LunaLinkNodeTracker: Write command {CommandId} for node '{NodeId}' was not sent: {Reason}",
                    cmd.CommandId, nodeId, ex.Message);
                return new TagWriteAckMessage
                {
                    SeqRef = cmd.SeqRef,
                    CommandId = cmd.CommandId,
                    Status = LunaLinkWriteStatus.Failed,
                    ErrorMessage = ex.Message
                };
            }

            // Wait up to 5 seconds for the ack
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));
            var registration = timeoutCts.Token.Register(() => tcs.TrySetResult(new TagWriteAckMessage { CommandId = cmd.CommandId, Status = LunaLinkWriteStatus.Unknown }));
            try
            {
                return await tcs.Task;
            }
            finally
            {
                registration.Dispose();
            }
        }
        finally
        {
            _pendingWrites.TryRemove(cmd.SeqRef, out _);
        }
    }

    /// <summary>
    /// Called by LunaLinkServer when a TagWriteAck frame arrives from a node.
    /// Resolves the pending TaskCompletionSource for the matching SeqRef.
    /// </summary>
    [Obsolete("Use the overload with the sending node: an ack is only accepted from the node the command went to.")]
    public void ResolveWriteAck(TagWriteAckMessage ack)
    {
        if (_pendingWrites.TryGetValue(ack.SeqRef, out var pending))
            ResolveWriteAck(pending.NodeId, ack);
    }

    /// <summary>
    /// Resolves a pending write with an ack received from <paramref name="fromNodeId"/>. The ack must come
    /// from the node the command was sent to and carry its CommandId; anything else is ignored, so one node
    /// cannot forge the outcome of a write to another.
    /// </summary>
    public bool ResolveWriteAck(string fromNodeId, TagWriteAckMessage ack)
    {
        if (!_pendingWrites.TryGetValue(ack.SeqRef, out var pending)) return false;
        if (!string.Equals(pending.NodeId, fromNodeId, StringComparison.Ordinal) ||
            // 1.0 nodes do not echo CommandId; when an ack carries one it must match.
            (pending.CommandId != null && !string.IsNullOrEmpty(ack.CommandId) &&
             !string.Equals(pending.CommandId, ack.CommandId, StringComparison.Ordinal)))
        {
            _logger.LogWarning("LunaLinkNodeTracker: Ignored write ack for SeqRef {SeqRef} from node '{From}': it does not match the pending command.",
                ack.SeqRef, fromNodeId);
            return false;
        }
        return pending.Completion.TrySetResult(ack);
    }

    /// <summary>
    /// Reads the tag list and metadata of a node that negotiated <c>browse-v1</c> (spec sections 7.18 and 7.19),
    /// paging until the node reports no more tags.
    /// </summary>
    public async Task<IReadOnlyList<LunaLinkTagInventory>> BrowseAsync(string nodeId, string? pathPrefix = null,
        int pageSize = 0, CancellationToken ct = default)
    {
        if (!_nodes.TryGetValue(nodeId, out var state) || !state.Connection.IsAlive)
            throw new InvalidOperationException($"Node '{nodeId}' is not connected.");
        if (!state.Connection.PeerCapabilities.Browse)
            throw new NotSupportedException($"Node '{nodeId}' did not negotiate browse-v1.");

        var result = new List<LunaLinkTagInventory>();
        var offset = 0;
        for (var page = 0; page < 10_000; page++)
        {
            var requestId = Guid.NewGuid().ToString("N");
            var tcs = new TaskCompletionSource<BrowseRespMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingBrowse[requestId] = tcs;
            try
            {
                var conn = state.Connection;
                await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.BrowseReq, new BrowseReqMessage
                {
                    RequestId = requestId,
                    Offset = offset,
                    MaxItems = pageSize,
                    PathPrefix = pathPrefix
                }), ct);
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeout.CancelAfter(TimeSpan.FromSeconds(10));
                var resp = await tcs.Task.WaitAsync(timeout.Token);
                if (resp.Error != null) throw new InvalidOperationException($"Node '{nodeId}' could not browse: {resp.Error}");
                result.AddRange(resp.Tags);
                if (result.Count > MaxBrowseItems)
                    throw new InvalidOperationException($"Node '{nodeId}' returned more than {MaxBrowseItems} tags; browse aborted.");
                if (!resp.HasMore || resp.NextOffset <= offset) break;
                offset = resp.NextOffset;
            }
            finally { _pendingBrowse.TryRemove(requestId, out _); }
        }
        return result;
    }

    internal void ResolveBrowse(BrowseRespMessage resp)
    {
        if (_pendingBrowse.TryGetValue(resp.RequestId, out var tcs)) tcs.TrySetResult(resp);
    }

    /// <summary>Sends an operator acknowledgement of an event to the node (spec section 7.20). False if not sent.</summary>
    public async Task<bool> SendEventAckAsync(string nodeId, LunaLinkEventAck ack, CancellationToken ct = default)
    {
        if (!_nodes.TryGetValue(nodeId, out var state) || !state.Connection.IsAlive || !state.Connection.PeerCapabilities.Events)
            return false;
        var conn = state.Connection;
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.EventAck, new EventAckMessage
        {
            EventId = ack.EventId.ToByteArray(),
            AckedBy = ack.AckedBy,
            AckedAtMs = ack.AckedAt.ToUnixTimeMilliseconds(),
            Comment = ack.Comment
        }), ct);
        return true;
    }

    /// <summary>
    /// Broadcasts tag deltas to all connected nodes, filtered by their active subscriptions.
    /// </summary>
    public Task BroadcastTagDeltaAsync(TagDeltaMessage delta, CancellationToken ct = default) =>
        BroadcastTagDeltaAsync(delta, sourceNodeId: null, ct);

    /// <summary>
    /// Sends values received from <paramref name="sourceNodeId"/> to every other node subscribed to them
    /// (spec section 7.3). The source node never gets its own values back.
    /// </summary>
    public Task BroadcastTagDeltaAsync(TagDeltaMessage delta, string? sourceNodeId, CancellationToken ct = default) =>
        BroadcastTagDeltaAsync(delta, sourceNodeId, onlyMasterDeltaNodes: false, ct);

    /// <param name="onlyMasterDeltaNodes">Only nodes that negotiated <c>master-delta</c>.</param>
    public async Task BroadcastTagDeltaAsync(TagDeltaMessage delta, string? sourceNodeId, bool onlyMasterDeltaNodes, CancellationToken ct = default)
    {
        var tasks = _nodes.Values
            .Where(n => n.Connection.IsAlive && !string.Equals(n.NodeId, sourceNodeId, StringComparison.Ordinal))
            .Where(n => !onlyMasterDeltaNodes || n.Connection.PeerCapabilities.MasterDelta)
            .Select(async n =>
            {
                var filteredDeltas = delta.Deltas.Where(item =>
                    n.SubscribedTags == null ||
                    n.SubscribedTags.ContainsKey(LunaLinkSerializer.BytesToGuid(item.TagId))
                ).ToArray();

                if (filteredDeltas.Length == 0) return;

                try
                {
                    var conn = n.Connection;
                    var chunks = LunaLinkChunker.Chunk(filteredDeltas, conn.PeerCapabilities.MaxPayloadBytes, out var skipped);
                    if (skipped > 0)
                        _logger.LogWarning(
                            "LunaLinkNodeTracker: {Count} values exceed the payload limit of node '{NodeId}' and were not broadcast.",
                            skipped, n.NodeId);
                    foreach (var chunk in chunks)
                    {
                        var frame = conn.BuildMessageFrame(LunaLinkMessageType.TagDelta, new TagDeltaMessage
                        {
                            Deltas = chunk,
                            BatchTimestampMs = delta.BatchTimestampMs
                        });
                        if (onlyMasterDeltaNodes)
                        {
                            // Forwarded values are best effort: drop them for a node that is not reading.
                            if (!conn.TrySend(frame))
                            {
                                LunaLinkTelemetry.ForwardDrops.Add(chunk.Length);
                                _logger.LogDebug("LunaLinkNodeTracker: Node '{NodeId}' is not reading; {Count} forwarded values dropped.", n.NodeId, chunk.Length);
                            }
                        }
                        else
                        {
                            await conn.SendAsync(frame, ct);
                        }
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "LunaLinkNodeTracker: Broadcast failed for node '{NodeId}'.", n.NodeId);
                }
            });

        await Task.WhenAll(tasks);
    }
}

public record NodeState(
    string NodeId,
    string NodeName,
    LunaLinkConnection Connection,
    DateTimeOffset LastHeartbeat,
    float CpuPercent = 0,
    int ConnectedDeviceCount = 0,
    long AvailableMemoryBytes = 0,
    long PendingOutboxBatches = 0,
    long PendingOutboxTagValues = 0,
    long PendingOutboxBytes = 0,
    double OldestOutboxAgeSeconds = 0,
    long? LastSuccessfulSyncMs = null,
    long ConnectedAtMs = 0,
    long ReconnectCount = 0,
    ConcurrentDictionary<Guid, bool>? SubscribedTags = null,
    long SequenceGapCount = 0,
    long? LastExpectedSequence = null,
    long? LastReceivedSequence = null,
    LunaLinkDeviceInventory[]? Devices = null,
    LunaLinkTagInventory[]? Tags = null
)
{
    /// <summary>Registry entry the node authenticated with; null in Shared mode.</summary>
    public LunaLinkNodeEntry? Entry { get; init; }

    /// <summary>Node clock minus master clock at the last heartbeat, if it exceeded the threshold.</summary>
    public TimeSpan? ClockSkew { get; init; }
}
