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

/// <summary>Tag inventory and metadata (spec section 7.7). Keys 8 to 12 are the 2.0 metadata fields.</summary>
[MessagePackObject]
public sealed record LunaLinkTagInventory(
    [property: Key(0)] string Id,
    [property: Key(1)] string Name,
    [property: Key(2)] string Description,
    [property: Key(3)] string Unit,
    [property: Key(4)] string? CurrentValue,
    [property: Key(5)] byte Quality,
    [property: Key(6)] string DataType,
    [property: Key(7)] long TimestampMs)
{
    /// <summary>Hierarchical path with <c>/</c> separators, for example <c>Site/Area/Device/Tag</c>.</summary>
    [Key(8)] public string? Path { get; init; }
    /// <summary>Lower end of the engineering range.</summary>
    [Key(9)] public double? RangeLow { get; init; }
    /// <summary>Upper end of the engineering range.</summary>
    [Key(10)] public double? RangeHigh { get; init; }
    /// <summary>Whether the master may write this tag.</summary>
    [Key(11)] public bool Writable { get; init; }
    /// <summary>Absolute change below which the node does not report a new value.</summary>
    [Key(12)] public double? Deadband { get; init; }
}

public sealed record LunaLinkInventory(
    LunaLinkDeviceInventory[] Devices,
    LunaLinkTagInventory[] Tags);

public sealed record LunaLinkHistoryCursor(DateTimeOffset Timestamp, Guid TagId);
public sealed record LunaLinkHistoryBatch(
    IReadOnlyList<LunaLinkTagSnapshot> Samples,
    LunaLinkHistoryCursor Cursor,
    bool HasMore);

/// <summary>A discrete event (spec section 5.6).</summary>
public sealed record LunaLinkEvent(
    Guid EventId,
    ushort Severity,
    string Message,
    DateTimeOffset Timestamp,
    Guid? SourceTagId = null,
    string? Category = null,
    bool RequiresAck = false,
    bool Active = true)
{
    /// <summary>Creates an event with a new <see cref="EventId"/>.</summary>
    public static LunaLinkEvent Create(ushort severity, string message, Guid? sourceTagId = null,
        string? category = null, bool requiresAck = false, bool active = true, DateTimeOffset? timestamp = null) =>
        new(Guid.NewGuid(), severity, message, timestamp ?? DateTimeOffset.UtcNow, sourceTagId, category, requiresAck, active);

    internal EventItem ToWire() => new()
    {
        EventId = EventId.ToByteArray(),
        SourceTagId = SourceTagId?.ToByteArray(),
        Severity = Severity,
        Message = Message,
        TimestampMs = Timestamp.ToUnixTimeMilliseconds(),
        Category = Category,
        RequiresAck = RequiresAck,
        Active = Active
    };

    internal static LunaLinkEvent FromWire(EventItem e) => new(
        e.EventId is { Length: 16 } id ? new Guid(id) : Guid.Empty,
        e.Severity,
        e.Message ?? "",
        DateTimeOffset.FromUnixTimeMilliseconds(e.TimestampMs),
        e.SourceTagId is { Length: 16 } s ? new Guid(s) : null,
        e.Category,
        e.RequiresAck,
        e.Active);
}

/// <summary>An operator acknowledgement of an event (spec section 7.20).</summary>
public sealed record LunaLinkEventAck(Guid EventId, string? AckedBy, DateTimeOffset AckedAt, string? Comment = null);

public interface ILunaLinkClientCallback
{
    Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct);
    /// <summary>Applies a value received from the master (snapshot or <c>master-delta</c>).</summary>
    Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType);
    Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct);
    Task<int> GetConnectedDeviceCountAsync(CancellationToken ct);
    /// <summary>Devices and tags with metadata. Also used to answer <c>BrowseReq</c>.</summary>
    Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) =>
        Task.FromResult(new LunaLinkInventory([], []));
    Task<LunaLinkHistoryBatch> GetHistoryBatchAsync(
        LunaLinkHistoryCursor cursor, int limit, CancellationToken ct) =>
        Task.FromResult(new LunaLinkHistoryBatch([], cursor, false));
    Task<long> CountHistorySamplesAsync(LunaLinkHistoryCursor? after, CancellationToken ct) =>
        Task.FromResult(0L);
    /// <summary>The master acknowledged an event on behalf of an operator.</summary>
    Task OnEventAcknowledgedAsync(LunaLinkEventAck ack, CancellationToken ct) => Task.CompletedTask;
}
