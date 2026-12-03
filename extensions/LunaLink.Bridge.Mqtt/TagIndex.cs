using System.Globalization;
using Microsoft.Extensions.Logging;

namespace LunaLink.Bridge.Mqtt;

/// <summary>What the bridge knows about one tag of one node.</summary>
internal sealed class TagMeta
{
    /// <summary>Sparkplug metric name or JSON topic key: Path, else Name, else the tag id.</summary>
    public required string Key { get; init; }
    public Guid? TagId { get; init; }
    /// <summary>Name as the node knows it (used for writes of tags without a GUID).</summary>
    public string? TagName { get; init; }
    public string? Path { get; init; }
    public LunaLinkDataType Type { get; init; }
    public string? Unit { get; init; }
    public string? Description { get; init; }
    public double? RangeLow { get; init; }
    public double? RangeHigh { get; init; }
    public bool Writable { get; init; }

    public object? Value { get; set; }
    public DateTimeOffset Timestamp { get; set; }
    public LunaLinkQuality Quality { get; set; } = LunaLinkQuality.Good;
    public bool HasValue { get; set; }
}

/// <summary>Lookup of <see cref="TagMeta"/> by metric key, tag id and tag name.</summary>
internal sealed class TagIndex
{
    private readonly Dictionary<string, TagMeta> _byKey = new(StringComparer.Ordinal);
    private readonly Dictionary<Guid, TagMeta> _byId = new();
    private readonly Dictionary<string, TagMeta> _byName = new(StringComparer.Ordinal);

    public IReadOnlyCollection<TagMeta> All => _byKey.Values;
    public int Count => _byKey.Count;

    public void Clear()
    {
        _byKey.Clear();
        _byId.Clear();
        _byName.Clear();
    }

    /// <summary>Adds the tag. The first tag with a given key wins; a duplicate key is ignored.</summary>
    public bool Add(TagMeta tag)
    {
        if (!_byKey.TryAdd(tag.Key, tag)) return false;
        if (tag.TagId is { } id) _byId.TryAdd(id, tag);
        if (!string.IsNullOrEmpty(tag.TagName)) _byName.TryAdd(tag.TagName, tag);
        if (!string.IsNullOrEmpty(tag.Path)) _byName.TryAdd(tag.Path, tag);
        return true;
    }

    public TagMeta? Find(Guid tagId, string? tagName)
    {
        if (_byId.TryGetValue(tagId, out var byId)) return byId;
        if (!string.IsNullOrEmpty(tagName) && _byName.TryGetValue(tagName, out var byName)) return byName;
        return null;
    }

    public TagMeta? FindByKey(string key) => _byKey.TryGetValue(key, out var t) ? t : null;

    public static string KeyFor(Guid tagId, string? tagName) =>
        string.IsNullOrEmpty(tagName) ? tagId.ToString("N") : tagName;

    public static TagMeta FromInventory(LunaLinkTagInventory inv)
    {
        Guid? id = Guid.TryParse(inv.Id, out var g) ? g : null;
        var path = string.IsNullOrWhiteSpace(inv.Path) ? null : inv.Path;
        var key = path ?? (string.IsNullOrWhiteSpace(inv.Name) ? (id?.ToString("N") ?? "tag") : inv.Name);
        var type = Enum.TryParse<LunaLinkDataType>(inv.DataType, true, out var t) ? t : LunaLinkDataType.String;
        var meta = new TagMeta
        {
            Key = key,
            TagId = id,
            TagName = string.IsNullOrWhiteSpace(inv.Name) ? null : inv.Name,
            Path = path,
            Type = type,
            Unit = string.IsNullOrEmpty(inv.Unit) ? null : inv.Unit,
            Description = string.IsNullOrEmpty(inv.Description) ? null : inv.Description,
            RangeLow = inv.RangeLow,
            RangeHigh = inv.RangeHigh,
            Writable = inv.Writable
        };
        if (inv.CurrentValue != null && TryParseText(inv.CurrentValue, type, out var v))
        {
            meta.Value = v;
            meta.HasValue = true;
            meta.Timestamp = inv.TimestampMs > 0 ? DateTimeOffset.FromUnixTimeMilliseconds(inv.TimestampMs) : DateTimeOffset.UtcNow;
            meta.Quality = Enum.IsDefined((LunaLinkQuality)inv.Quality) ? (LunaLinkQuality)inv.Quality : LunaLinkQuality.Good;
        }
        return meta;
    }

    public static TagMeta FromPoint(LunaLinkDataPoint p) => new()
    {
        Key = KeyFor(p.TagId, p.TagName),
        TagId = p.TagId,
        TagName = p.TagName,
        Type = p.DataType
    };

    private static bool TryParseText(string text, LunaLinkDataType type, out object? value)
    {
        value = null;
        var ci = CultureInfo.InvariantCulture;
        switch (type)
        {
            case LunaLinkDataType.Bool:
                if (bool.TryParse(text, out var b)) { value = b; return true; }
                if (text is "0" or "1") { value = text == "1"; return true; }
                return false;
            case LunaLinkDataType.Int16 when short.TryParse(text, NumberStyles.Integer, ci, out var i16): value = i16; return true;
            case LunaLinkDataType.UInt16 when ushort.TryParse(text, NumberStyles.Integer, ci, out var u16): value = u16; return true;
            case LunaLinkDataType.Int32 when int.TryParse(text, NumberStyles.Integer, ci, out var i32): value = i32; return true;
            case LunaLinkDataType.UInt32 when uint.TryParse(text, NumberStyles.Integer, ci, out var u32): value = u32; return true;
            case LunaLinkDataType.Float32 when float.TryParse(text, NumberStyles.Float, ci, out var f): value = f; return true;
            case LunaLinkDataType.Float64 when double.TryParse(text, NumberStyles.Float, ci, out var d): value = d; return true;
            case LunaLinkDataType.String or LunaLinkDataType.Enum or LunaLinkDataType.Json: value = text; return true;
            default: return false;
        }
    }

    /// <summary>Reads the tag list of a node. Returns null when the node cannot be browsed.</summary>
    public static async Task<IReadOnlyList<LunaLinkTagInventory>?> BrowseAsync(
        LunaLinkNodeTracker tracker, string nodeId, LunaLinkMqttBridgeOptions options, ILogger log, CancellationToken ct)
    {
        var attempts = Math.Max(1, options.BrowseAttempts);
        for (var attempt = 1; attempt <= attempts; attempt++)
        {
            try
            {
                using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                attemptCts.CancelAfter(Math.Max(100, options.BrowseTimeoutMs));
                return await tracker.BrowseAsync(nodeId, null, 0, attemptCts.Token);
            }
            catch (NotSupportedException)
            {
                log.LogInformation("Node '{NodeId}' does not support browse-v1; tags are published as they arrive.", nodeId);
                return null;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (OperationCanceledException)
            {
                log.LogWarning("Browse of node '{NodeId}' timed out (attempt {Attempt}/{Attempts}).", nodeId, attempt, attempts);
                if (attempt < attempts) await Task.Delay(Math.Max(0, options.BrowseRetryDelayMs), ct);
            }
            catch (Exception ex)
            {
                log.LogWarning("Browse of node '{NodeId}' failed (attempt {Attempt}/{Attempts}): {Error}", nodeId, attempt, attempts, ex.Message);
                if (attempt < attempts) await Task.Delay(Math.Max(0, options.BrowseRetryDelayMs), ct);
            }
        }
        return null;
    }
}
