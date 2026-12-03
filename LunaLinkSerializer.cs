using System;
using MessagePack;
using K4os.Compression.LZ4;

namespace LunaLink;

/// <summary>
/// Serializes/deserializes LunaLink MessagePack payloads with optional LZ4 compression.
/// Compression is applied when payload > 256 bytes and compresses to smaller size.
/// </summary>
public static class LunaLinkSerializer
{
    private const int CompressionThreshold = 256;

    public static (byte[] payload, LunaLinkFlags flags) Serialize<T>(T message, bool forceCompress = false) =>
        Serialize(message, allowCompression: true, lz4Block: false, forceCompress);

    /// <summary>Serializes for a specific peer; never compresses when the peer cannot decompress.</summary>
    public static (byte[] payload, LunaLinkFlags flags) Serialize<T>(T message, LunaLinkPeerCapabilities peer) =>
        Serialize(message, peer.AllowCompression, peer.Lz4Block, forceCompress: false);

    private static (byte[] payload, LunaLinkFlags flags) Serialize<T>(T message, bool allowCompression, bool lz4Block, bool forceCompress)
    {
        var raw = MessagePackSerializer.Serialize(message);

        if (allowCompression && (forceCompress || raw.Length >= CompressionThreshold))
        {
            var compressed = lz4Block ? EncodeLz4Block(raw) : LZ4Pickler.Pickle(raw);
            if (compressed.Length < raw.Length)
                return (compressed, LunaLinkFlags.Compressed);
        }

        return (raw, LunaLinkFlags.None);
    }

    /// <summary>Decodes a payload that uses the 1.x container when compressed.</summary>
    public static T Deserialize<T>(byte[] payload, LunaLinkFlags flags) => Deserialize<T>(payload, flags, lz4Block: false);

    /// <summary>Decodes a payload; <paramref name="lz4Block"/> selects the portable container (spec section 4.2.1).</summary>
    public static T Deserialize<T>(byte[] payload, LunaLinkFlags flags, bool lz4Block) =>
        Deserialize<T>(payload, flags, lz4Block, LunaLinkFrame.MaxPayloadSize);

    /// <summary>
    /// Decodes a payload. A compressed payload may not expand beyond <paramref name="maxDecompressedBytes"/>;
    /// the length is checked before anything is allocated.
    /// </summary>
    public static T Deserialize<T>(byte[] payload, LunaLinkFlags flags, bool lz4Block, int maxDecompressedBytes)
    {
        var raw = (flags & LunaLinkFlags.Compressed) != 0
            ? (lz4Block ? DecodeLz4Block(payload, maxDecompressedBytes) : DecodePickler(payload, maxDecompressedBytes))
            : payload;
        var message = MessagePackSerializer.Deserialize<T>(raw);
        Validate(message);
        return message;
    }

    // A peer can send nil where a message or an array element is expected. Reject that at the
    // decoder so handlers never see a null message or a null item (spec section 13: decode failure).
    private static void Validate<T>(T message)
    {
        switch (message)
        {
            case null:
                throw new InvalidDataException($"Payload decodes to nil instead of {typeof(T).Name}.");
            case TagDeltaMessage m:
                m.Deltas ??= [];
                RequireItems(m.Deltas, nameof(TagDeltaMessage.Deltas));
                if (m.Events != null) RequireItems(m.Events, nameof(TagDeltaMessage.Events));
                break;
            case SnapshotRespMessage m:
                m.Tags ??= [];
                RequireItems(m.Tags, nameof(SnapshotRespMessage.Tags));
                break;
            case HistoryBatchMessage m:
                m.Samples ??= [];
                RequireItems(m.Samples, nameof(HistoryBatchMessage.Samples));
                break;
            case BrowseRespMessage m:
                m.Tags ??= [];
                RequireItems(m.Tags, nameof(BrowseRespMessage.Tags));
                break;
            case HeartbeatMessage m:
                m.Devices ??= [];
                m.Tags ??= [];
                RequireItems(m.Devices, nameof(HeartbeatMessage.Devices));
                RequireItems(m.Tags, nameof(HeartbeatMessage.Tags));
                break;
            case HelloMessage m:
                m.Capabilities ??= [];
                RequireItems(m.Capabilities, nameof(HelloMessage.Capabilities));
                break;
            case HelloAckMessage m:
                m.Capabilities ??= [];
                m.SupportedVersions ??= [];
                RequireItems(m.Capabilities, nameof(HelloAckMessage.Capabilities));
                break;
            case SubscribeMessage m:
                m.TagIds ??= [];
                RequireItems(m.TagIds, nameof(SubscribeMessage.TagIds));
                break;
        }
    }

    private static void RequireItems<TItem>(TItem[] items, string field)
    {
        foreach (var item in items)
            if (item is null) throw new InvalidDataException($"{field} contains a nil element.");
    }

    /// <summary>
    /// Decodes the 1.x container (K4os <c>LZ4Pickler</c> version 0, spec section 4.2) without trusting its
    /// length field: the uncompressed size is computed and checked against <paramref name="maxBytes"/> before
    /// the buffer is allocated, so a forged Diff cannot make the receiver allocate gigabytes.
    /// </summary>
    public static byte[] DecodePickler(ReadOnlySpan<byte> payload, int maxBytes)
    {
        if (payload.Length < 1) throw new InvalidDataException("Compressed payload is empty.");
        var header = payload[0];
        if ((header & 0x3F) != 0) throw new InvalidDataException($"Unsupported compression container header 0x{header:x2}.");
        var width = (header >> 6) switch { 0 => 0, 1 => 1, 2 => 2, _ => 4 };
        if (payload.Length < 1 + width) throw new InvalidDataException("Compressed payload is truncated.");
        long diff = width switch
        {
            0 => 0,
            1 => payload[1],
            2 => System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(payload[1..]),
            _ => System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(payload[1..])
        };
        var data = payload[(1 + width)..];
        var limit = Math.Min(maxBytes, LunaLinkFrame.MaxPayloadSize);
        if (diff == 0)
        {
            if (data.Length > limit) throw new InvalidDataException("Payload exceeds the receive limit.");
            return data.ToArray();
        }
        var length = data.Length + diff;
        if (length > limit)
            throw new InvalidDataException($"Compressed payload announces {length} bytes, above the limit of {limit}.");
        var target = new byte[length];
        var decoded = LZ4Codec.Decode(data, target);
        if (decoded != length)
            throw new InvalidDataException($"Compressed payload decoded to {decoded} bytes instead of {length}.");
        return target;
    }

    /// <summary>Encodes the portable container: ULEB128 uncompressed length followed by a raw LZ4 block.</summary>
    public static byte[] EncodeLz4Block(ReadOnlySpan<byte> raw)
    {
        var target = new byte[10 + LZ4Codec.MaximumOutputSize(raw.Length)];
        var offset = WriteUleb128(target, (uint)raw.Length);
        var written = LZ4Codec.Encode(raw, target.AsSpan(offset), LZ4Level.L00_FAST);
        if (written <= 0) throw new InvalidOperationException("LZ4 compression failed.");
        return target.AsSpan(0, offset + written).ToArray();
    }

    /// <summary>Decodes the portable container; throws if the block does not yield exactly the announced length.</summary>
    public static byte[] DecodeLz4Block(ReadOnlySpan<byte> payload) => DecodeLz4Block(payload, LunaLinkFrame.MaxPayloadSize);

    /// <summary>Decodes the portable container, refusing an announced length above <paramref name="maxBytes"/>.</summary>
    public static byte[] DecodeLz4Block(ReadOnlySpan<byte> payload, int maxBytes)
    {
        var length = ReadUleb128(payload, out var offset);
        if (length < 1 || length > Math.Min(maxBytes, LunaLinkFrame.MaxPayloadSize))
            throw new InvalidDataException($"lz4-block: invalid uncompressed length {length}.");
        var target = new byte[length];
        var decoded = LZ4Codec.Decode(payload[offset..], target);
        if (decoded != length)
            throw new InvalidDataException($"lz4-block: block decoded to {decoded} bytes, expected {length}.");
        return target;
    }

    private static int WriteUleb128(Span<byte> target, uint value)
    {
        var i = 0;
        do
        {
            var b = (byte)(value & 0x7F);
            value >>= 7;
            if (value != 0) b |= 0x80;
            target[i++] = b;
        } while (value != 0);
        return i;
    }

    private static long ReadUleb128(ReadOnlySpan<byte> source, out int consumed)
    {
        long result = 0;
        var shift = 0;
        for (consumed = 0; consumed < source.Length && consumed < 5; )
        {
            var b = source[consumed++];
            result |= (long)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return result;
            shift += 7;
        }
        throw new InvalidDataException("lz4-block: truncated or oversized length prefix.");
    }

    // Guid ↔ 16-byte helpers
    public static byte[] GuidToBytes(Guid g) => g.ToByteArray();
    public static Guid BytesToGuid(byte[] b) => new(b);
}
