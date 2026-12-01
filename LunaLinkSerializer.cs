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
        Serialize(message, allowCompression: true, forceCompress);

    /// <summary>Serializes for a specific peer; never compresses when the peer cannot decompress.</summary>
    public static (byte[] payload, LunaLinkFlags flags) Serialize<T>(T message, LunaLinkPeerCapabilities peer) =>
        Serialize(message, peer.AllowCompression, forceCompress: false);

    private static (byte[] payload, LunaLinkFlags flags) Serialize<T>(T message, bool allowCompression, bool forceCompress)
    {
        var raw = MessagePackSerializer.Serialize(message);

        if (allowCompression && (forceCompress || raw.Length >= CompressionThreshold))
        {
            var compressed = LZ4Pickler.Pickle(raw);
            if (compressed.Length < raw.Length)
                return (compressed, LunaLinkFlags.Compressed);
        }

        return (raw, LunaLinkFlags.None);
    }

    public static T Deserialize<T>(byte[] payload, LunaLinkFlags flags)
    {
        if ((flags & LunaLinkFlags.Compressed) != 0)
        {
            var decompressed = LZ4Pickler.Unpickle(payload);
            return MessagePackSerializer.Deserialize<T>(decompressed);
        }

        return MessagePackSerializer.Deserialize<T>(payload);
    }

    // Guid ↔ 16-byte helpers
    public static byte[] GuidToBytes(Guid g) => g.ToByteArray();
    public static Guid BytesToGuid(byte[] b) => new(b);
}
