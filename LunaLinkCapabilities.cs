using System.Globalization;

namespace LunaLink;

/// <summary>
/// What was negotiated with a peer during Hello. The master uses it to decide whether it may compress
/// frames for a node and how large each payload may be; both sides use the 2.0 feature flags.
/// </summary>
public sealed record LunaLinkPeerCapabilities(bool AllowCompression, int MaxPayloadBytes)
{
    /// <summary>A peer that did not restrict anything: compression allowed, protocol maximum payload.</summary>
    public static LunaLinkPeerCapabilities Default { get; } = new(true, LunaLinkFrame.MaxPayloadSize);

    /// <summary>Compressed payloads use the portable container (spec section 4.2.1).</summary>
    public bool Lz4Block { get; init; }
    /// <summary>The CRC is neither written nor checked (spec section 3.3).</summary>
    public bool NoCrc { get; init; }
    /// <summary>Granted delivery window; 1 is stop-and-wait.</summary>
    public int Window { get; init; } = 1;
    public bool Goodbye { get; init; }
    public bool MasterDelta { get; init; }
    public bool Browse { get; init; }
    public bool Events { get; init; }
    public bool Arrays { get; init; }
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

    public const string Goodbye = "goodbye";
    public const string WindowPrefix = "window=";
    public const string Lz4Block = "lz4-block";
    public const string NoCrc = "no-crc";
    public const string MasterDelta = "master-delta";
    public const string BrowseV1 = "browse-v1";
    public const string EventsV1 = "events-v1";
    public const string ArraysV1 = "arrays-v1";

    /// <summary>Smallest accepted <c>max-payload</c>. Every fixed-size master message fits well below it.</summary>
    public const int MinMaxPayloadBytes = 512;

    /// <summary>Largest window a node may offer (spec section 6.4).</summary>
    public const int MaxWindow = 256;

    public static string MaxPayload(int bytes) => MaxPayloadPrefix + bytes.ToString(CultureInfo.InvariantCulture);
    public static string Window(int n) => WindowPrefix + n.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// Evaluates the capabilities a node requested in Hello, with the 1.1 defaults: no TLS-only
    /// features and a window of up to 64.
    /// </summary>
    public static bool TryNegotiate(
        IEnumerable<string>? requested,
        out LunaLinkPeerCapabilities negotiated,
        out string[] accepted,
        out string? error) =>
        TryNegotiate(requested, isTls: false, allowNoCrc: false, maxWindow: 64, out negotiated, out accepted, out error);

    /// <summary>
    /// Evaluates the capabilities a node requested in Hello. Unknown tokens are ignored so that
    /// informative tokens (such as <c>tag-delta</c>) and future tokens do not break negotiation.
    /// </summary>
    /// <param name="requested">Tokens from <see cref="HelloMessage.Capabilities"/>.</param>
    /// <param name="isTls">The connection is protected by TLS; required for <c>no-crc</c>.</param>
    /// <param name="allowNoCrc">The master is configured to accept <c>no-crc</c>.</param>
    /// <param name="maxWindow">Largest delivery window the master grants.</param>
    /// <param name="negotiated">What the master must apply when talking to this node.</param>
    /// <param name="accepted">Tokens to return in <see cref="HelloAckMessage.Capabilities"/>.</param>
    /// <param name="error">Reason to reject the Hello when the request is malformed.</param>
    public static bool TryNegotiate(
        IEnumerable<string>? requested,
        bool isTls,
        bool allowNoCrc,
        int maxWindow,
        out LunaLinkPeerCapabilities negotiated,
        out string[] accepted,
        out string? error)
    {
        var allowCompression = true;
        int? maxPayload = null;
        int? window = null;
        bool lz4Block = false, noCrc = false, goodbye = false, masterDelta = false, browse = false, events = false, arrays = false;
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
            else if (token.StartsWith(WindowPrefix, StringComparison.OrdinalIgnoreCase))
            {
                var value = token[WindowPrefix.Length..];
                if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) || n < 1 || n > MaxWindow)
                {
                    error = $"Invalid capability '{Shorten(token)}': window must be 1 to {MaxWindow}.";
                    break;
                }
                window = Math.Min(window ?? int.MaxValue, n);
            }
            else if (token.Equals(Lz4Block, StringComparison.OrdinalIgnoreCase)) lz4Block = true;
            else if (token.Equals(NoCrc, StringComparison.OrdinalIgnoreCase)) noCrc = true;
            else if (token.Equals(Goodbye, StringComparison.OrdinalIgnoreCase)) goodbye = true;
            else if (token.Equals(MasterDelta, StringComparison.OrdinalIgnoreCase)) masterDelta = true;
            else if (token.Equals(BrowseV1, StringComparison.OrdinalIgnoreCase)) browse = true;
            else if (token.Equals(EventsV1, StringComparison.OrdinalIgnoreCase)) events = true;
            else if (token.Equals(ArraysV1, StringComparison.OrdinalIgnoreCase)) arrays = true;
        }

        if (error != null)
        {
            negotiated = LunaLinkPeerCapabilities.Default;
            accepted = [];
            return false;
        }

        var effectiveMax = Math.Min(maxPayload ?? LunaLinkFrame.MaxPayloadSize, LunaLinkFrame.MaxPayloadSize);
        var grantedWindow = window is int w ? Math.Max(1, Math.Min(w, Math.Max(1, maxWindow))) : 1;
        noCrc = noCrc && isTls && allowNoCrc;
        // lz4-block only matters when the node can decompress at all.
        lz4Block = lz4Block && allowCompression;

        negotiated = new LunaLinkPeerCapabilities(allowCompression, effectiveMax)
        {
            Lz4Block = lz4Block,
            NoCrc = noCrc,
            Window = grantedWindow,
            Goodbye = goodbye,
            MasterDelta = masterDelta,
            Browse = browse,
            Events = events,
            Arrays = arrays
        };

        var tokens = new List<string> { NegotiationV1 };
        if (!allowCompression) tokens.Add(NoCompression);
        if (maxPayload != null) tokens.Add(MaxPayload(effectiveMax));
        if (goodbye) tokens.Add(Goodbye);
        if (window != null) tokens.Add(Window(grantedWindow));
        if (lz4Block) tokens.Add(Lz4Block);
        if (noCrc) tokens.Add(NoCrc);
        if (masterDelta) tokens.Add(MasterDelta);
        if (browse) tokens.Add(BrowseV1);
        if (events) tokens.Add(EventsV1);
        if (arrays) tokens.Add(ArraysV1);
        accepted = [.. tokens];
        return true;
    }

    /// <summary>Tokens a node sends in Hello: informative feature tokens, receive restrictions and 2.0 features.</summary>
    internal static string[] BuildNodeCapabilities(LunaLinkOptions options)
    {
        var tokens = new List<string> { "tag-delta", "heartbeat", "snapshot", "write", "history-sync-v1" };
        if (!options.AcceptCompressedFrames) tokens.Add(NoCompression);
        if (options.MaxReceivePayloadBytes < LunaLinkFrame.MaxPayloadSize)
            tokens.Add(MaxPayload(Math.Max(MinMaxPayloadBytes, options.MaxReceivePayloadBytes)));
        tokens.Add(Goodbye);
        if (options.DeliveryWindow > 1) tokens.Add(Window(Math.Min(options.DeliveryWindow, MaxWindow)));
        if (options.UseLz4Block && options.AcceptCompressedFrames) tokens.Add(Lz4Block);
        if (options.UseTls && options.AllowNoCrc) tokens.Add(NoCrc);
        if (options.AcceptMasterDeltas) tokens.Add(MasterDelta);
        tokens.Add(BrowseV1);
        tokens.Add(EventsV1);
        tokens.Add(ArraysV1);
        return [.. tokens];
    }

    /// <summary>Reads the features a master granted in HelloAck (node side).</summary>
    internal static LunaLinkPeerCapabilities ParseGranted(IEnumerable<string>? granted, LunaLinkOptions options)
    {
        var set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var window = 1;
        foreach (var raw in granted ?? [])
        {
            var token = raw?.Trim() ?? "";
            if (token.StartsWith(WindowPrefix, StringComparison.OrdinalIgnoreCase) &&
                int.TryParse(token[WindowPrefix.Length..], NumberStyles.None, CultureInfo.InvariantCulture, out var n))
                window = Math.Clamp(n, 1, Math.Max(1, options.DeliveryWindow));
            else
                set.Add(token);
        }
        // What the node sends to the master: the master can always decompress and accepts 4 MiB.
        return new LunaLinkPeerCapabilities(true, LunaLinkFrame.MaxPayloadSize)
        {
            Lz4Block = set.Contains(Lz4Block),
            NoCrc = set.Contains(NoCrc) && options.UseTls,
            Window = window,
            Goodbye = set.Contains(Goodbye),
            MasterDelta = set.Contains(MasterDelta),
            Browse = set.Contains(BrowseV1),
            Events = set.Contains(EventsV1),
            Arrays = set.Contains(ArraysV1)
        };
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
