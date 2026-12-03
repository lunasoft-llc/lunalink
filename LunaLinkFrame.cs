using System;
using System.Buffers.Binary;

namespace LunaLink;

/// <summary>
/// LunaLink binary protocol frame.
/// Header layout (15 bytes):
///   [MAGIC:4][VERSION:1][MSG_TYPE:1][FLAGS:1][SEQ:4][PAYLOAD_LEN:4]
/// CRC16 (2 bytes) is appended at the end of the frame.
/// Magic: 0x4C4C4E4B ("LLNK")
/// </summary>
public readonly struct LunaLinkFrame
{
    public const uint Magic = 0x4C4C4E4B; // "LLNK"
    public const byte ProtocolVersion = 1;
    /// <summary>Frame versions this implementation accepts (spec section 13).</summary>
    public static readonly byte[] SupportedVersions = [1];
    public const int HeaderSize = 15;
    public const int MaxPayloadSize = 4 * 1024 * 1024; // 4 MB

    public uint MagicBytes { get; init; }
    public byte Version { get; init; }
    public LunaLinkMessageType MessageType { get; init; }
    public LunaLinkFlags Flags { get; init; }
    public uint SequenceNumber { get; init; }
    public byte[] Payload { get; init; }

    public bool IsCompressed => (Flags & LunaLinkFlags.Compressed) != 0;
    public bool RequiresAck => (Flags & LunaLinkFlags.RequiresAck) != 0;
    [Obsolete("IsFragment was never used and is removed in protocol revision 2.0. The bit is reserved.")]
    public bool IsFragment => (Flags & (LunaLinkFlags)0x04) != 0;

    // --- Write ---

    public void WriteTo(Span<byte> buffer) => WriteTo(buffer, writeCrc: true);

    /// <summary>Writes the frame; with <paramref name="writeCrc"/> false the CRC field is 0 (<c>no-crc</c>, spec section 3.3).</summary>
    public void WriteTo(Span<byte> buffer, bool writeCrc)
    {
        if (buffer.Length < TotalSize)
            throw new ArgumentException($"Buffer too small. Expected {TotalSize}, got {buffer.Length}");

        BinaryPrimitives.WriteUInt32BigEndian(buffer[0..], Magic);
        buffer[4] = Version;
        buffer[5] = (byte)MessageType;
        buffer[6] = (byte)Flags;
        BinaryPrimitives.WriteUInt32BigEndian(buffer[7..], SequenceNumber);
        BinaryPrimitives.WriteUInt32BigEndian(buffer[11..], (uint)Payload.Length);

        Payload.CopyTo(buffer[15..]);

        ushort crc = writeCrc ? ComputeCrc16(buffer[..(15 + Payload.Length)]) : (ushort)0;
        BinaryPrimitives.WriteUInt16BigEndian(buffer[(15 + Payload.Length)..], crc);
    }

    public int TotalSize => HeaderSize + Payload.Length + 2;

    // --- Read ---

    public static bool TryReadHeader(ReadOnlySpan<byte> buffer, out uint magic, out byte version,
        out LunaLinkMessageType msgType, out LunaLinkFlags flags, out uint seq, out uint payloadLen)
    {
        magic = 0; version = 0; msgType = 0; flags = 0; seq = 0; payloadLen = 0;

        if (buffer.Length < HeaderSize)
            return false;

        magic = BinaryPrimitives.ReadUInt32BigEndian(buffer[0..]);
        if (magic != Magic) return false;

        version = buffer[4];
        msgType = (LunaLinkMessageType)buffer[5];
        flags = (LunaLinkFlags)buffer[6];
        seq = BinaryPrimitives.ReadUInt32BigEndian(buffer[7..]);
        payloadLen = BinaryPrimitives.ReadUInt32BigEndian(buffer[11..]);
        return true;
    }

    public static LunaLinkFrame FromBuffer(ReadOnlySpan<byte> header, byte[] payload)
    {
        var version = header[4];
        var msgType = (LunaLinkMessageType)header[5];
        var flags = (LunaLinkFlags)header[6];
        var seq = BinaryPrimitives.ReadUInt32BigEndian(header[7..]);
        return new LunaLinkFrame
        {
            MagicBytes = Magic,
            Version = version,
            MessageType = msgType,
            Flags = flags,
            SequenceNumber = seq,
            Payload = payload
        };
    }

    // Validates CRC of full frame buffer (header + payload + crc)
    public static bool ValidateCrc(ReadOnlySpan<byte> fullFrame, int payloadLen)
    {
        int dataLen = 15 + payloadLen;
        if (fullFrame.Length < dataLen + 2) return false;
        ushort expected = BinaryPrimitives.ReadUInt16BigEndian(fullFrame[dataLen..]);
        ushort actual = ComputeCrc16(fullFrame[..dataLen]);
        return expected == actual;
    }

    // CRC-16/CCITT-FALSE
    public static ushort ComputeCrc16(ReadOnlySpan<byte> data)
    {
        ushort crc = 0xFFFF;
        foreach (var b in data)
        {
            crc ^= (ushort)(b << 8);
            for (int i = 0; i < 8; i++)
                crc = (crc & 0x8000) != 0 ? (ushort)((crc << 1) ^ 0x1021) : (ushort)(crc << 1);
        }
        return crc;
    }
}

[Flags]
public enum LunaLinkFlags : byte
{
    None = 0,
    Compressed = 1 << 0,
    RequiresAck = 1 << 1,
    [Obsolete("IsFragment was never used and is removed in protocol revision 2.0. The bit is reserved.")]
    IsFragment = 1 << 2
}

public enum LunaLinkMessageType : byte
{
    Hello = 0x01,
    HelloAck = 0x02,
    TagDelta = 0x03,
    TagWriteCmd = 0x04,
    TagWriteAck = 0x05,
    Heartbeat = 0x06,
    HeartbeatAck = 0x07,
    SnapshotReq = 0x08,
    SnapshotResp = 0x09,
    Subscribe = 0x0A,
    Error = 0x0B,
    Ping = 0x0C,
    Pong = 0x0D,
    Ack = 0x0E,
    TagDeltaAck = 0x0F,
    HistoryBatch = 0x10,
    HistoryBatchAck = 0x11,
    Goodbye = 0x12,
    BrowseReq = 0x13,
    BrowseResp = 0x14,
    EventAck = 0x15
}
