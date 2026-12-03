using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LunaLink;

/// <summary>
/// One node in the registry (spec section 11.1). Tokens are stored only as SHA-256 digests.
/// </summary>
public sealed record LunaLinkNodeEntry
{
    public required string NodeId { get; init; }
    /// <summary>Lowercase hex SHA-256 digests of up to two active tokens. Two allow rotation without downtime.</summary>
    public IReadOnlyList<string> TokenHashes { get; init; } = [];
    /// <summary>Optional SHA-256 (hex) or SHA-1 thumbprint of the node certificate.</summary>
    public string? CertificateThumbprint { get; init; }
    public bool Enabled { get; init; } = true;
    /// <summary>Tags the node may publish: GUIDs, or name prefixes ending in <c>/</c> or <c>*</c>. Empty: any tag.</summary>
    public IReadOnlyList<string> OwnedTags { get; init; } = [];
    /// <summary>Tags the master may write. Same syntax. Empty: none.</summary>
    public IReadOnlyList<string> WritableTags { get; init; } = [];
    /// <summary>
    /// Tags of other nodes this node may subscribe to: GUIDs, <c>node:&lt;NodeId&gt;</c> for every tag bound to that
    /// node, or <c>*</c>. A node can always subscribe to its own tags. Empty: only its own.
    /// </summary>
    public IReadOnlyList<string> ReadableTags { get; init; } = [];
}

/// <summary>Source of node credentials and permissions for <see cref="LunaLinkAuthMode.PerNode"/> and <see cref="LunaLinkAuthMode.Certificate"/>.</summary>
public interface ILunaLinkNodeRegistry
{
    /// <summary>The entry for <paramref name="nodeId"/>, or null if the node is unknown.</summary>
    ValueTask<LunaLinkNodeEntry?> FindAsync(string nodeId, CancellationToken ct);

    /// <summary>
    /// The node whose <c>OwnedTags</c> lists <paramref name="tagId"/> as a GUID, if any. Used so that a node owning
    /// tags by name cannot claim a TagId that is explicitly assigned to another node. The default returns null.
    /// </summary>
    ValueTask<string?> FindExplicitOwnerAsync(Guid tagId, CancellationToken ct) => ValueTask.FromResult<string?>(null);
}

/// <summary>Helpers for registry entries.</summary>
public static class LunaLinkNodeRegistry
{
    /// <summary>Lowercase hex SHA-256 of a token, as stored in <see cref="LunaLinkNodeEntry.TokenHashes"/>.</summary>
    public static string HashToken(string token) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(token))).ToLowerInvariant();

    /// <summary>Constant-time check of a presented token against the stored digests.</summary>
    public static bool TokenMatches(LunaLinkNodeEntry entry, string? presented)
    {
        if (presented == null) return false;
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes(presented));
        var match = false;
        foreach (var stored in entry.TokenHashes.Take(2))
        {
            byte[] expected;
            try { expected = Convert.FromHexString(stored); }
            catch (FormatException) { continue; }
            // Evaluate every entry so the time does not depend on which one matched.
            match |= expected.Length == digest.Length && CryptographicOperations.FixedTimeEquals(expected, digest);
        }
        return match;
    }

    /// <summary>True if the certificate subject CN or a SAN URI <c>urn:lunalink:node:&lt;NodeId&gt;</c> names the node.</summary>
    public static bool CertificateNamesNode(X509Certificate2 certificate, string nodeId)
    {
        if (string.Equals(certificate.GetNameInfo(X509NameType.SimpleName, false), nodeId, StringComparison.Ordinal))
            return true;
        var expected = "urn:lunalink:node:" + nodeId;
        foreach (var ext in certificate.Extensions)
        {
            if (ext is X509SubjectAlternativeNameExtension san)
            {
                // URIs are not exposed directly; parse the raw data.
                var reader = new System.Formats.Asn1.AsnReader(san.RawData, System.Formats.Asn1.AsnEncodingRules.DER);
                var seq = reader.ReadSequence();
                while (seq.HasData)
                {
                    var tag = seq.PeekTag();
                    if (tag.TagClass == System.Formats.Asn1.TagClass.ContextSpecific && tag.TagValue == 6)
                    {
                        var uri = seq.ReadCharacterString(System.Formats.Asn1.UniversalTagNumber.IA5String,
                            new System.Formats.Asn1.Asn1Tag(System.Formats.Asn1.TagClass.ContextSpecific, 6));
                        if (string.Equals(uri, expected, StringComparison.Ordinal)) return true;
                    }
                    else seq.ReadEncodedValue();
                }
            }
        }
        return false;
    }

    /// <summary>True if the certificate matches a stored SHA-256 or SHA-1 thumbprint.</summary>
    public static bool ThumbprintMatches(X509Certificate2 certificate, string thumbprint)
    {
        var t = thumbprint.Replace(":", "").Replace(" ", "");
        return string.Equals(certificate.GetCertHashString(HashAlgorithmName.SHA256), t, StringComparison.OrdinalIgnoreCase) ||
               string.Equals(certificate.Thumbprint, t, StringComparison.OrdinalIgnoreCase);
    }

    internal static string? ExplicitOwner(IEnumerable<LunaLinkNodeEntry> entries, Guid tagId) =>
        entries.FirstOrDefault(e => e.OwnedTags.Any(p => Guid.TryParse(p, out var g) && g == tagId))?.NodeId;

    /// <summary>True if <paramref name="patterns"/> covers the tag (GUID or name prefix). Empty list returns <paramref name="whenEmpty"/>.</summary>
    public static bool Covers(IReadOnlyList<string> patterns, Guid tagId, string? tagName, bool whenEmpty)
    {
        if (patterns.Count == 0) return whenEmpty;
        foreach (var pattern in patterns)
        {
            if (Guid.TryParse(pattern, out var g))
            {
                if (g == tagId) return true;
                continue;
            }
            if (tagName == null) continue;
            if (pattern == "*") return true;
            if (pattern.EndsWith('*'))
            {
                if (tagName.StartsWith(pattern[..^1], StringComparison.Ordinal)) return true;
            }
            else if (pattern.EndsWith('/'))
            {
                if (tagName.StartsWith(pattern, StringComparison.Ordinal)) return true;
            }
            else if (string.Equals(pattern, tagName, StringComparison.Ordinal)) return true;
        }
        return false;
    }
}

/// <summary>In-memory registry, for tests and applications that keep credentials elsewhere.</summary>
public sealed class LunaLinkInMemoryNodeRegistry : ILunaLinkNodeRegistry
{
    private readonly ConcurrentDictionary<string, LunaLinkNodeEntry> _entries = new(StringComparer.Ordinal);

    public LunaLinkInMemoryNodeRegistry(IEnumerable<LunaLinkNodeEntry>? entries = null)
    {
        foreach (var e in entries ?? []) _entries[e.NodeId] = e;
    }

    public void Upsert(LunaLinkNodeEntry entry) => _entries[entry.NodeId] = entry;
    public bool Remove(string nodeId) => _entries.TryRemove(nodeId, out _);

    public ValueTask<LunaLinkNodeEntry?> FindAsync(string nodeId, CancellationToken ct) =>
        ValueTask.FromResult(_entries.TryGetValue(nodeId, out var e) ? e : null);

    public ValueTask<string?> FindExplicitOwnerAsync(Guid tagId, CancellationToken ct) =>
        ValueTask.FromResult(LunaLinkNodeRegistry.ExplicitOwner(_entries.Values, tagId));
}

/// <summary>
/// Registry stored in a JSON file and reloaded when the file changes, so tokens can be rotated without a restart.
/// Format: <c>{ "nodes": [ { "nodeId": "...", "tokenHashes": ["&lt;sha256 hex&gt;"], "certificateThumbprint": null,
/// "enabled": true, "ownedTags": [], "writableTags": [] } ] }</c>.
/// </summary>
public sealed class LunaLinkFileNodeRegistry : ILunaLinkNodeRegistry
{
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    private readonly string _path;
    private readonly object _gate = new();
    private DateTime _loadedWriteTime = DateTime.MinValue;
    private Dictionary<string, LunaLinkNodeEntry> _entries = new(StringComparer.Ordinal);

    public LunaLinkFileNodeRegistry(string path) => _path = path;

    public ValueTask<LunaLinkNodeEntry?> FindAsync(string nodeId, CancellationToken ct)
    {
        Reload();
        lock (_gate) return ValueTask.FromResult(_entries.TryGetValue(nodeId, out var e) ? e : null);
    }

    public ValueTask<string?> FindExplicitOwnerAsync(Guid tagId, CancellationToken ct)
    {
        Reload();
        lock (_gate) return ValueTask.FromResult(LunaLinkNodeRegistry.ExplicitOwner(_entries.Values, tagId));
    }

    /// <summary>Writes a registry file. Used by tools and tests.</summary>
    public static void Save(string path, IEnumerable<LunaLinkNodeEntry> entries)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        var temp = path + ".tmp";
        File.WriteAllText(temp, JsonSerializer.Serialize(new RegistryFile { Nodes = entries.ToList() }, Json));
        File.Move(temp, path, true);
    }

    private void Reload()
    {
        var info = new FileInfo(_path);
        if (!info.Exists)
        {
            lock (_gate) { _entries = new(StringComparer.Ordinal); _loadedWriteTime = DateTime.MinValue; }
            return;
        }
        var stamp = info.LastWriteTimeUtc;
        lock (_gate)
        {
            if (stamp == _loadedWriteTime) return;
        }
        RegistryFile? file;
        try
        {
            file = JsonSerializer.Deserialize<RegistryFile>(File.ReadAllText(_path), Json);
        }
        catch (IOException) { return; } // being replaced; keep the previous version
        var map = new Dictionary<string, LunaLinkNodeEntry>(StringComparer.Ordinal);
        foreach (var e in file?.Nodes ?? []) map[e.NodeId] = e;
        lock (_gate) { _entries = map; _loadedWriteTime = stamp; }
    }

    private sealed class RegistryFile
    {
        public List<LunaLinkNodeEntry> Nodes { get; set; } = [];
    }
}
