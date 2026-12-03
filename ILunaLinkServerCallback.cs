using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace LunaLink;

/// <summary>A tag value received from a node.</summary>
public sealed record LunaLinkDataPoint(
    Guid TagId,
    string? TagName,
    object? Value,
    LunaLinkQuality Quality,
    DateTimeOffset Timestamp,
    LunaLinkDataType DataType);

public interface ILunaLinkServerCallback
{
    Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct);

    /// <summary>Called once per value by the default <see cref="ProcessBatchAsync"/>.</summary>
    [Obsolete("Implement ProcessBatchAsync instead: it receives the NodeId, the NodeSequence, all values of a batch and a CancellationToken.")]
    Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType) =>
        Task.CompletedTask;

    /// <summary>
    /// Processes all values of one batch from a node. <paramref name="nodeSequence"/> is the batch NodeSequence
    /// (spec section 8). The default implementation calls <see cref="ProcessDataPointAsync"/> once per value,
    /// so applications written against 1.x keep working.
    /// </summary>
    async Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
#pragma warning disable CS0618
        foreach (var p in points)
            await ProcessDataPointAsync(p.TagId, p.TagName, p.Value, p.Quality, p.Timestamp, p.DataType);
#pragma warning restore CS0618
    }

    Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct);
    Task OnNodeHeartbeatAsync(string nodeId, HeartbeatMessage heartbeat, CancellationToken ct) => Task.CompletedTask;
    Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct) => Task.CompletedTask;
    Task ProcessHistoryBatchAsync(string nodeId, IReadOnlyList<LunaLinkTagSnapshot> samples, CancellationToken ct) =>
        Task.CompletedTask;

    /// <summary>A node session ended (spec section 6.6).</summary>
    Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct) => Task.CompletedTask;

    /// <summary>A node published a value for a tag it does not own (spec section 11.2).</summary>
    Task OnUnauthorizedTagAsync(string nodeId, Guid tagId, string? tagName, CancellationToken ct) => Task.CompletedTask;

    /// <summary>The node clock differs from the master clock by more than the threshold (spec section 7.7).</summary>
    Task OnClockSkewAsync(string nodeId, TimeSpan skew, CancellationToken ct) => Task.CompletedTask;

    /// <summary>Events received from a node, already deduplicated by EventId (spec section 8.7).</summary>
    Task ProcessEventsAsync(string nodeId, IReadOnlyList<LunaLinkEvent> events, CancellationToken ct) => Task.CompletedTask;
}
