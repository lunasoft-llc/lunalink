using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace LunaLink;

/// <summary>
/// Tracks all active LunaLink node connections on the Master side.
/// Thread-safe. Provides broadcast and unicast send operations.
/// </summary>
public sealed class LunaLinkNodeTracker
{
    private readonly ConcurrentDictionary<string, NodeState> _nodes = new();
    private readonly ILogger<LunaLinkNodeTracker> _logger;

    public LunaLinkNodeTracker(ILogger<LunaLinkNodeTracker> logger)
    {
        _logger = logger;
    }

    public void RegisterConnection(string nodeId, string nodeName, LunaLinkConnection conn)
    {
        NodeState? replaced = null;
        _nodes.AddOrUpdate(nodeId,
            _ => NewState(nodeId, nodeName, conn),
            (_, existing) =>
            {
                replaced = existing;
                return NewState(nodeId, nodeName, conn);
            });

        // A node may reconnect before its previous socket is detected as dead, or a second
        // process may be configured with the same NodeId. The newest connection wins; the
        // previous one is closed so it cannot keep sending data under the same identity.
        if (replaced != null && !ReferenceEquals(replaced.Connection, conn))
        {
            _logger.LogWarning(
                "LunaLinkNodeTracker: Node '{NodeId}' registered again from {NewRemote}; closing previous connection from {OldRemote}.",
                nodeId, conn.RemoteEndpoint, replaced.Connection.RemoteEndpoint);
            _ = replaced.Connection.DisposeAsync().AsTask();
        }

        _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' registered. Total: {Count}", nodeId, _nodes.Count);
    }

    private static NodeState NewState(string nodeId, string nodeName, LunaLinkConnection conn) =>
        new(nodeId, nodeName, conn, DateTimeOffset.UtcNow, SubscribedTags: new ConcurrentDictionary<Guid, bool>());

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
                _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' removed. Total: {Count}", nodeId, _nodes.Count);
                return true;
            }
            // The state was replaced concurrently (e.g. heartbeat update); re-check.
        }
        return false;
    }

    public void UpdateHeartbeat(string nodeId, HeartbeatMessage hb)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
        {
            _nodes[nodeId] = state with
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
            };
        }
    }

    public IReadOnlyList<NodeState> GetAllNodes() => _nodes.Values.ToList();

    public NodeState? GetNode(string nodeId)
        => _nodes.TryGetValue(nodeId, out var s) ? s : null;

    public void RecordSequenceGap(string nodeId, long expected, long received)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
            _nodes[nodeId] = state with
            {
                SequenceGapCount = state.SequenceGapCount + 1,
                LastExpectedSequence = expected,
                LastReceivedSequence = received
            };
    }

    public void ResolveSequenceGap(string nodeId)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
            _nodes[nodeId] = state with
            {
                SequenceGapCount = 0,
                LastExpectedSequence = null,
                LastReceivedSequence = null
            };
    }

    private readonly ConcurrentDictionary<uint, TaskCompletionSource<TagWriteAckMessage>> _pendingWrites = new();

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
        cmd.CommandId ??= Guid.NewGuid().ToString("N");
        if (!cmd.QueryOnly && cmd.ExpiresAtMs == 0)
            cmd.ExpiresAtMs = DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds();
        cmd.SeqRef = unchecked((uint)Interlocked.Increment(ref _writeSequence));
        if (!_nodes.TryGetValue(nodeId, out var state) || !state.Connection.IsAlive)
        {
            _logger.LogWarning("LunaLinkNodeTracker: Cannot send write to node '{NodeId}' — not connected.", nodeId);
            return new TagWriteAckMessage { CommandId = cmd.CommandId, Status = LunaLinkWriteStatus.Unknown };
        }

        var tcs = new TaskCompletionSource<TagWriteAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingWrites[cmd.SeqRef] = tcs;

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
    public void ResolveWriteAck(TagWriteAckMessage ack)
    {
        if (_pendingWrites.TryGetValue(ack.SeqRef, out var tcs))
        {
            tcs.TrySetResult(ack);
        }
    }

    /// <summary>
    /// Broadcasts tag deltas to all connected nodes, filtered by their active subscriptions.
    /// </summary>
    public async Task BroadcastTagDeltaAsync(TagDeltaMessage delta, CancellationToken ct = default)
    {
        var tasks = _nodes.Values
            .Where(n => n.Connection.IsAlive)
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
                        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.TagDelta, new TagDeltaMessage
                        {
                            Deltas = chunk,
                            BatchTimestampMs = delta.BatchTimestampMs
                        }), ct);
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
);
