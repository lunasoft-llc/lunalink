using MessagePack;

namespace LunaLink;

// ── HELLO (Node → Master) ──────────────────────────────────────────────
[MessagePackObject]
public sealed class HelloMessage
{
    [Key(0)] public string NodeId { get; set; } = "";
    [Key(1)] public string NodeName { get; set; } = "";
    [Key(2)] public string Version { get; set; } = "";
    [Key(3)] public string[] Capabilities { get; set; } = [];
    [Key(4)] public long TimestampMs { get; set; }
    [Key(5)] public string? AuthToken { get; set; }
}

// ── HELLO_ACK (Master → Node) ─────────────────────────────────────────
[MessagePackObject]
public sealed class HelloAckMessage
{
    [Key(0)] public string AssignedNodeId { get; set; } = "";
    [Key(1)] public long ServerTimeMs { get; set; }
    [Key(2)] public int HeartbeatIntervalSeconds { get; set; } = 5;
    [Key(3)] public bool Accepted { get; set; }
    [Key(4)] public string? RejectReason { get; set; }
    /// <summary>Capabilities the master honours for this node. Contains <c>caps-v1</c> when negotiation is supported.</summary>
    [Key(5)] public string[] Capabilities { get; set; } = [];
    /// <summary>Frame versions the master accepts (spec section 7.2).</summary>
    [Key(6)] public byte[] SupportedVersions { get; set; } = [];
}

// ── TAG_DELTA (both directions) ────────────────────────────────────────
[MessagePackObject]
public sealed class TagDeltaMessage
{
    [Key(0)] public TagDeltaItem[] Deltas { get; set; } = [];
    [Key(1)] public long BatchTimestampMs { get; set; }
    [Key(2)] public long NodeSequence { get; set; }
    [Key(3)] public bool IsResyncBaseline { get; set; }
    /// <summary>Events carried in this batch (spec section 8.7). Only with <c>events-v1</c>.</summary>
    [Key(4)] public EventItem[]? Events { get; set; }
}

/// <summary>A discrete event on the wire (spec section 5.6).</summary>
[MessagePackObject]
public sealed class EventItem
{
    [Key(0)] public byte[] EventId { get; set; } = [];
    [Key(1)] public byte[]? SourceTagId { get; set; }
    [Key(2)] public ushort Severity { get; set; }
    [Key(3)] public string Message { get; set; } = "";
    [Key(4)] public long TimestampMs { get; set; }
    [Key(5)] public string? Category { get; set; }
    [Key(6)] public bool RequiresAck { get; set; }
    [Key(7)] public bool Active { get; set; } = true;
}

[MessagePackObject]
public sealed class TagDeltaAckMessage
{
    [Key(0)] public long NodeSequence { get; set; }
    [Key(1)] public bool Accepted { get; set; }
    [Key(2)] public long ExpectedSequence { get; set; }
    [Key(3)] public bool Duplicate { get; set; }
    [Key(4)] public string? Error { get; set; }
}

[MessagePackObject]
public sealed class TagDeltaItem
{
    [Key(0)] public byte[] TagId { get; set; } = []; // Guid as 16 bytes
    [Key(1)] public byte[] ValueBytes { get; set; } = [];
    [Key(2)] public byte Quality { get; set; }        // LunaLinkQuality enum value
    [Key(3)] public long TimestampMs { get; set; }
    [Key(4)] public byte DataType { get; set; }       // LunaLinkDataType enum value
    [Key(5)] public string? TagName { get; set; }
}

[MessagePackObject]
public sealed class HistoryBatchMessage
{
    [Key(0)] public string BatchId { get; set; } = "";
    [Key(1)] public TagDeltaItem[] Samples { get; set; } = [];
    [Key(2)] public long CursorTimestampMs { get; set; }
    [Key(3)] public byte[] CursorTagId { get; set; } = [];
    [Key(4)] public bool HasMore { get; set; }
}

[MessagePackObject]
public sealed class HistoryBatchAckMessage
{
    [Key(0)] public string BatchId { get; set; } = "";
    [Key(1)] public bool Accepted { get; set; }
    [Key(2)] public string? Error { get; set; }
}

// ── TAG_WRITE_CMD (Master → Node) ─────────────────────────────────────
[MessagePackObject]
public sealed class TagWriteCmdMessage
{
    [Key(0)] public uint SeqRef { get; set; }
    [Key(1)] public byte[] TagId { get; set; } = [];
    [Key(2)] public byte[] ValueBytes { get; set; } = [];
    [Key(3)] public byte DataType { get; set; }
    [Key(4)] public string? TagName { get; set; }
    [Key(5)] public string? CommandId { get; set; }
    [Key(6)] public long ExpiresAtMs { get; set; }
    [Key(7)] public bool QueryOnly { get; set; }
}

// ── TAG_WRITE_ACK (Node → Master) ─────────────────────────────────────
[MessagePackObject]
public sealed class TagWriteAckMessage
{
    [Key(0)] public uint SeqRef { get; set; }
    [Key(1)] public bool Success { get; set; }
    [Key(2)] public string? ErrorMessage { get; set; }
    [Key(3)] public string? CommandId { get; set; }
    [Key(4)] public LunaLinkWriteStatus Status { get; set; }
}

// ── HEARTBEAT (Node → Master) ─────────────────────────────────────────
[MessagePackObject]
public sealed class HeartbeatMessage
{
    [Key(0)] public long TimestampMs { get; set; }
    [Key(1)] public int ConnectedDeviceCount { get; set; }
    [Key(2)] public float CpuPercent { get; set; }
    [Key(3)] public long AvailableMemoryBytes { get; set; }
    [Key(4)] public long PendingOutboxBatches { get; set; }
    [Key(5)] public long PendingOutboxTagValues { get; set; }
    [Key(6)] public long PendingOutboxBytes { get; set; }
    [Key(7)] public double OldestOutboxAgeSeconds { get; set; }
    [Key(8)] public long? LastSuccessfulSyncMs { get; set; }
    [Key(9)] public long ConnectedAtMs { get; set; }
    [Key(10)] public long ReconnectCount { get; set; }
    [Key(11)] public LunaLinkDeviceInventory[] Devices { get; set; } = [];
    [Key(12)] public LunaLinkTagInventory[] Tags { get; set; } = [];
    [Key(13)] public string HistorySyncMode { get; set; } = "parallel";
    [Key(14)] public bool HistorySyncActive { get; set; }
    [Key(15)] public long HistorySyncedSamples { get; set; }
    [Key(16)] public long HistoryRemainingSamples { get; set; }
    [Key(17)] public long HistoryTotalSamples { get; set; }
    [Key(18)] public double HistorySyncPercent { get; set; }
    [Key(19)] public string? HistorySyncError { get; set; }
}

// ── HEARTBEAT_ACK (Master → Node) ─────────────────────────────────────
[MessagePackObject]
public sealed class HeartbeatAckMessage
{
    [Key(0)] public long ServerTimeMs { get; set; }
}

// ── SNAPSHOT_REQ (Node → Master) ──────────────────────────────────────
[MessagePackObject]
public sealed class SnapshotReqMessage
{
    [Key(0)] public byte[][]? TagIds { get; set; } // null = all tags
}

// ── SNAPSHOT_RESP (Master → Node) ─────────────────────────────────────
[MessagePackObject]
public sealed class SnapshotRespMessage
{
    [Key(0)] public TagDeltaItem[] Tags { get; set; } = [];
    [Key(1)] public long ServerTimeMs { get; set; }
}

// ── SUBSCRIBE (Node → Master) ─────────────────────────────────────────
[MessagePackObject]
public sealed class SubscribeMessage
{
    [Key(0)] public byte[][] TagIds { get; set; } = [];
}

// ── ERROR (both directions) ────────────────────────────────────────────
[MessagePackObject]
public sealed class ErrorMessage
{
    [Key(0)] public int Code { get; set; }
    [Key(1)] public string Message { get; set; } = "";
}

// ── GOODBYE (Node → Master) ───────────────────────────────────────────
[MessagePackObject]
public sealed class GoodbyeMessage
{
    [Key(0)] public string? Reason { get; set; }
}

// ── BROWSE (Master ↔ Node) ────────────────────────────────────────────
[MessagePackObject]
public sealed class BrowseReqMessage
{
    [Key(0)] public string RequestId { get; set; } = "";
    [Key(1)] public int Offset { get; set; }
    [Key(2)] public int MaxItems { get; set; }
    [Key(3)] public string? PathPrefix { get; set; }
}

[MessagePackObject]
public sealed class BrowseRespMessage
{
    [Key(0)] public string RequestId { get; set; } = "";
    [Key(1)] public LunaLinkTagInventory[] Tags { get; set; } = [];
    [Key(2)] public bool HasMore { get; set; }
    [Key(3)] public int NextOffset { get; set; }
    [Key(4)] public string? Error { get; set; }
}

// ── EVENT_ACK (Master → Node) ─────────────────────────────────────────
[MessagePackObject]
public sealed class EventAckMessage
{
    [Key(0)] public byte[] EventId { get; set; } = [];
    [Key(1)] public string? AckedBy { get; set; }
    [Key(2)] public long AckedAtMs { get; set; }
    [Key(3)] public string? Comment { get; set; }
}

// ── PING / PONG ────────────────────────────────────────────────────────
[MessagePackObject]
public sealed class PingMessage
{
    [Key(0)] public long TimestampMs { get; set; }
}

[MessagePackObject]
public sealed class PongMessage
{
    [Key(0)] public long EchoTimestampMs { get; set; }
    [Key(1)] public long ServerTimestampMs { get; set; }
}

// ── ACK ────────────────────────────────────────────────────────────────
[MessagePackObject]
public sealed class AckMessage
{
    [Key(0)] public uint AckedSeq { get; set; }
}

public enum LunaLinkWriteStatus { Unknown, Succeeded, Failed, Expired }
