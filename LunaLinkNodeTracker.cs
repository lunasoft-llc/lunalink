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

    public void RegisterConnection(string nodeId, LunaLinkConnection conn)
    {
        _nodes[nodeId] = new NodeState(nodeId, conn, DateTimeOffset.UtcNow, SubscribedTags: new ConcurrentDictionary<Guid, bool>());
        _logger.LogInformation("LunaLinkNodeTracker: Node '{NodeId}' registered. Total: {Count}", nodeId, _nodes.Count);
    }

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

    public void UpdateHeartbeat(string nodeId, HeartbeatMessage hb)
    {
        if (_nodes.TryGetValue(nodeId, out var state))
        {
            _nodes[nodeId] = state with
            {
                LastHeartbeat = DateTimeOffset.UtcNow,
                CpuPercent = hb.CpuPercent,
                ConnectedDeviceCount = hb.ConnectedDeviceCount,
                AvailableMemoryBytes = hb.AvailableMemoryBytes
            };
        }
    }

    public IReadOnlyList<NodeState> GetAllNodes() => _nodes.Values.ToList();

    public NodeState? GetNode(string nodeId)
        => _nodes.TryGetValue(nodeId, out var s) ? s : null;

    /// <summary>
    /// Sends a write command to a specific node.
    /// </summary>
    public async Task SendWriteCommandAsync(string nodeId, TagWriteCmdMessage cmd, CancellationToken ct = default)
    {
        if (!_nodes.TryGetValue(nodeId, out var state) || !state.Connection.IsAlive)
        {
            _logger.LogWarning("LunaLinkNodeTracker: Cannot send write to node '{NodeId}' — not connected.", nodeId);
            return;
        }

        var (payload, flags) = LunaLinkSerializer.Serialize(cmd);
        var frame = state.Connection.BuildFrame(LunaLinkMessageType.TagWriteCmd, payload, flags);
        await state.Connection.SendAsync(frame, ct);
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
                    var filteredMessage = new TagDeltaMessage
                    {
                        Deltas = filteredDeltas,
                        BatchTimestampMs = delta.BatchTimestampMs
                    };
                    var (payload, flags) = LunaLinkSerializer.Serialize(filteredMessage);
                    var frame = n.Connection.BuildFrame(LunaLinkMessageType.TagDelta, payload, flags);
                    await n.Connection.SendAsync(frame, ct);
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
    LunaLinkConnection Connection,
    DateTimeOffset LastHeartbeat,
    float CpuPercent = 0,
    int ConnectedDeviceCount = 0,
    long AvailableMemoryBytes = 0,
    ConcurrentDictionary<Guid, bool>? SubscribedTags = null
);
