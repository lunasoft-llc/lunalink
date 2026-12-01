using System.Globalization;

namespace LunaLink;

/// <summary>
/// What a peer can receive, as negotiated during Hello. The master uses it to decide
/// whether it may compress frames for a node and how large each payload may be.
/// </summary>
public sealed record LunaLinkPeerCapabilities(bool AllowCompression, int MaxPayloadBytes)
{
    /// <summary>A peer that did not restrict anything: compression allowed, protocol maximum payload.</summary>
    public static LunaLinkPeerCapabilities Default { get; } = new(true, LunaLinkFrame.MaxPayloadSize);
}

/// <summary>Capability tokens exchanged in <see cref="HelloMessage.Capabilities"/> and <see cref="HelloAckMessage.Capabilities"/>.</summary>
public static class LunaLinkCapabilities
{
    /// <summary>Sent by a master in HelloAck to show that it understands and honours capability negotiation.</summary>
    public const string NegotiationV1 = "caps-v1";

    /// <summary>Node cannot decompress LZ4. The master must send every frame uncompressed.</summary>
    public const string NoCompression = "no-compression";

    /// <summary>Prefix of <c>max-payload=&lt;bytes&gt;</c>: the largest payload the node can receive.</summary>
    public const string MaxPayloadPrefix = "max-payload=";

    /// <summary>Smallest accepted <c>max-payload</c>. Every fixed-size master message fits well below it.</summary>
    public const int MinMaxPayloadBytes = 512;

    public static string MaxPayload(int bytes) => MaxPayloadPrefix + bytes.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// Evaluates the capabilities a node requested in Hello. Unknown tokens are ignored so that
    /// informative tokens (such as <c>tag-delta</c>) and future tokens do not break negotiation.
    /// </summary>
    /// <param name="requested">Tokens from <see cref="HelloMessage.Capabilities"/>.</param>
    /// <param name="negotiated">Restrictions the master must apply when sending to this node.</param>
    /// <param name="accepted">Tokens to return in <see cref="HelloAckMessage.Capabilities"/>.</param>
    /// <param name="error">Reason to reject the Hello when the request is malformed.</param>
    public static bool TryNegotiate(
        IEnumerable<string>? requested,
        out LunaLinkPeerCapabilities negotiated,
        out string[] accepted,
        out string? error)
    {
        var allowCompression = true;
        int? maxPayload = null;
        error = null;

        foreach (var raw in requested ?? [])
        {
            var token = raw?.Trim() ?? "";
            if (token.Equals(NoCompression, StringComparison.OrdinalIgnoreCase))
            {
                allowCompression = false;
            }
            else if (token.StartsWith(MaxPayloadPrefix, StringComparison.OrdinalIgnoreCase))
            {
                var value = token[MaxPayloadPrefix.Length..];
                if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
                {
                    error = $"Invalid capability '{Shorten(token)}'.";
                    break;
                }
                if (bytes < MinMaxPayloadBytes)
                {
                    error = $"Capability '{Shorten(token)}' is below the minimum of {MinMaxPayloadBytes} bytes.";
                    break;
                }
                // If repeated, the most restrictive value wins.
                maxPayload = Math.Min(maxPayload ?? int.MaxValue, bytes);
            }
        }

        if (error != null)
        {
            negotiated = LunaLinkPeerCapabilities.Default;
            accepted = [];
            return false;
        }

        var effectiveMax = Math.Min(maxPayload ?? LunaLinkFrame.MaxPayloadSize, LunaLinkFrame.MaxPayloadSize);
        negotiated = new LunaLinkPeerCapabilities(allowCompression, effectiveMax);

        var tokens = new List<string> { NegotiationV1 };
        if (!allowCompression) tokens.Add(NoCompression);
        if (maxPayload != null) tokens.Add(MaxPayload(effectiveMax));
        accepted = [.. tokens];
        return true;
    }

    /// <summary>Tokens a node sends in Hello: informative feature tokens plus any receive restrictions.</summary>
    internal static string[] BuildNodeCapabilities(LunaLinkOptions options)
    {
        var tokens = new List<string> { "tag-delta", "heartbeat", "snapshot", "write", "history-sync-v1" };
        if (!options.AcceptCompressedFrames) tokens.Add(NoCompression);
        if (options.MaxReceivePayloadBytes < LunaLinkFrame.MaxPayloadSize)
            tokens.Add(MaxPayload(Math.Max(MinMaxPayloadBytes, options.MaxReceivePayloadBytes)));
        return [.. tokens];
    }

    /// <summary>True if the node asked for restrictions that only a negotiating master will honour.</summary>
    internal static bool RequestsRestrictions(LunaLinkOptions options) =>
        !options.AcceptCompressedFrames || options.MaxReceivePayloadBytes < LunaLinkFrame.MaxPayloadSize;

    // Keeps peer-supplied text in a rejection short enough to fit the minimum payload limit.
    private static string Shorten(string token) => token.Length <= 40 ? token : token[..40] + "...";
}

/// <summary>Thrown when a message does not fit the payload limit negotiated with the peer.</summary>
public sealed class LunaLinkPayloadTooLargeException(int payloadBytes, int maxBytes)
    : IOException($"LunaLink payload of {payloadBytes} bytes exceeds the peer limit of {maxBytes} bytes.")
{
    public int PayloadBytes { get; } = payloadBytes;
    public int MaxBytes { get; } = maxBytes;
}

/// <summary>Splits tag values into groups whose encoded message stays within a payload limit.</summary>
internal static class LunaLinkChunker
{
    // Upper bound for everything around the item array in TagDelta / SnapshotResp:
    // outer array header, item array header (max 5 bytes) and the remaining scalar fields.
    internal const int EnvelopeBytes = 64;

    public static List<TagDeltaItem[]> Chunk(IReadOnlyList<TagDeltaItem> items, int maxPayloadBytes, out int skipped)
    {
        var budget = maxPayloadBytes - EnvelopeBytes;
        var chunks = new List<TagDeltaItem[]>();
        var current = new List<TagDeltaItem>();
        var used = 0;
        skipped = 0;

        foreach (var item in items)
        {
            var size = MessagePack.MessagePackSerializer.Serialize(item).Length;
            if (size > budget)
            {
                skipped++;
                continue;
            }
            if (used + size > budget && current.Count > 0)
            {
                chunks.Add([.. current]);
                current.Clear();
                used = 0;
            }
            current.Add(item);
            used += size;
        }

        if (current.Count > 0) chunks.Add([.. current]);
        return chunks;
    }
}
