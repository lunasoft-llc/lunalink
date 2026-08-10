using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace LunaLink;

public interface ILunaLinkServerCallback
{
    Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct);
    Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType);
    Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct);
    Task OnNodeHeartbeatAsync(string nodeId, HeartbeatMessage heartbeat, CancellationToken ct) => Task.CompletedTask;
    Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct) => Task.CompletedTask;
    Task ProcessHistoryBatchAsync(string nodeId, IReadOnlyList<LunaLinkTagSnapshot> samples, CancellationToken ct) =>
        Task.CompletedTask;
}
