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
    public static T Deserialize<T>(byte[] payload, LunaLinkFlags flags, bool lz4Block)
    {
        if ((flags & LunaLinkFlags.Compressed) != 0)
        {
            var decompressed = lz4Block ? DecodeLz4Block(payload) : LZ4Pickler.Unpickle(payload);
            return MessagePackSerializer.Deserialize<T>(decompressed);
        }

        return MessagePackSerializer.Deserialize<T>(payload);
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
    public static byte[] DecodeLz4Block(ReadOnlySpan<byte> payload)
    {
        var length = ReadUleb128(payload, out var offset);
        if (length < 1 || length > LunaLinkFrame.MaxPayloadSize)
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
