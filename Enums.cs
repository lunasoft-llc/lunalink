namespace LunaLink;

public enum LunaLinkDataType : byte
{
    Bool = 0,
    Int16 = 1,
    UInt16 = 2,
    Int32 = 3,
    UInt32 = 4,
    Float32 = 5,
    Float64 = 6,
    String = 7,
    Enum = 8,
    Json = 9,
    /// <summary>Array of 64-bit integers (<c>long[]</c>). Needs <c>arrays-v1</c>.</summary>
    Int64Array = 10,
    /// <summary>Array of 64-bit floats (<c>double[]</c>). Needs <c>arrays-v1</c>.</summary>
    Float64Array = 11,
    /// <summary>Array of strings (<c>string[]</c>). Needs <c>arrays-v1</c>.</summary>
    StringArray = 12,
    /// <summary>Raw bytes (<c>byte[]</c>). Needs <c>arrays-v1</c>.</summary>
    Blob = 13
}

public enum LunaLinkQuality : byte
{
    Good = 1,
    Bad = 2,
    Uncertain = 3,
    NotConnected = 4
}

/// <summary>Why a node session ended on the master (spec section 6.6).</summary>
public enum LunaLinkDisconnectReason
{
    ConnectionLost = 0,
    HeartbeatTimeout = 1,
    Replaced = 2,
    Goodbye = 3,
    ProtocolError = 4,
    ServerStopping = 5
}

/// <summary>Last known state of a node on the master.</summary>
public enum LunaLinkNodeConnectionState
{
    Offline = 0,
    Online = 1
}

/// <summary>How the master authenticates nodes (spec section 11.1).</summary>
public enum LunaLinkAuthMode
{
    /// <summary>Legacy: one shared token proves membership, not identity.</summary>
    Shared = 0,
    /// <summary>Each NodeId has its own tokens in the node registry.</summary>
    PerNode = 1,
    /// <summary>Mutual TLS; the client certificate is bound to the NodeId.</summary>
    Certificate = 2
}

/// <summary>What the master does with values for tags a node does not own (spec section 11.2).</summary>
public enum LunaLinkUnauthorizedTagMode
{
    Off = 0,
    Log = 1,
    Reject = 2
}

/// <summary>Codes carried in the <c>Error</c> message (spec section 7.12).</summary>
public enum LunaLinkErrorCode
{
    BadMagic = 1,
    FrameTooLarge = 2,
    NotAuthenticated = 3,
    UnsupportedVersion = 4,
    DecodeFailed = 5,
    RateLimited = 6,
    HeartbeatTimeout = 7,
    ShuttingDown = 8,
    UnauthorizedTag = 9
}
