using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using MessagePack;

namespace LunaLink;

public class LunaLinkTagSnapshot
{
    public Guid TagId { get; set; }
    public string? TagName { get; set; }
    public object? Value { get; set; }
    public LunaLinkQuality Quality { get; set; }
    public DateTimeOffset Timestamp { get; set; }
    public LunaLinkDataType DataType { get; set; }
}

[MessagePackObject]
public sealed record LunaLinkDeviceInventory(
    [property: Key(0)] string Id,
    [property: Key(1)] string Name,
    [property: Key(2)] string DriverId,
    [property: Key(3)] bool IsEnabled,
    [property: Key(4)] string HealthStatus,
    [property: Key(5)] long LastSeenAtMs);

[MessagePackObject]
public sealed record LunaLinkTagInventory(
    [property: Key(0)] string Id,
    [property: Key(1)] string Name,
    [property: Key(2)] string Description,
    [property: Key(3)] string Unit,
    [property: Key(4)] string? CurrentValue,
    [property: Key(5)] byte Quality,
    [property: Key(6)] string DataType,
    [property: Key(7)] long TimestampMs);

public sealed record LunaLinkInventory(
    LunaLinkDeviceInventory[] Devices,
    LunaLinkTagInventory[] Tags);

public sealed record LunaLinkHistoryCursor(DateTimeOffset Timestamp, Guid TagId);
public sealed record LunaLinkHistoryBatch(
    IReadOnlyList<LunaLinkTagSnapshot> Samples,
    LunaLinkHistoryCursor Cursor,
    bool HasMore);

public interface ILunaLinkClientCallback
{
    Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct);
    Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType);
    Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct);
    Task<int> GetConnectedDeviceCountAsync(CancellationToken ct);
    Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) =>
        Task.FromResult(new LunaLinkInventory([], []));
    Task<LunaLinkHistoryBatch> GetHistoryBatchAsync(
        LunaLinkHistoryCursor cursor, int limit, CancellationToken ct) =>
        Task.FromResult(new LunaLinkHistoryBatch([], cursor, false));
    Task<long> CountHistorySamplesAsync(LunaLinkHistoryCursor? after, CancellationToken ct) =>
        Task.FromResult(0L);
}
