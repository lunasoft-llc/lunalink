using System;
using System.Security.Cryptography.X509Certificates;

namespace LunaLink;

/// <summary>
/// Configuration for LunaLink protocol (both Server and Client).
/// Bound from appsettings.json section "LunaLink".
/// </summary>
public sealed class LunaLinkOptions
{
    public const string Section = "LunaLink";

    // Common
    public int Port { get; set; } = 7788;
    public bool UseTls { get; set; } = false;
    /// <summary>
    /// Server in <see cref="LunaLinkAuthMode.Shared"/> mode: the shared token. Client: the token this node presents
    /// (shared or per-node).
    /// </summary>
    public string? AuthToken { get; set; }
    public bool ClientCertificateRequired { get; set; } = false;

    /// <summary>
    /// Server: time a new connection has to finish the TLS handshake and then send a valid Hello.
    /// Connections that stay silent longer are closed so idle sockets cannot exhaust the master.
    /// </summary>
    public int HandshakeTimeoutSeconds { get; set; } = 10;

    /// <summary>Ignored. LunaLink is free and open source under the MIT license since 1.2.0.</summary>
    [Obsolete("LunaLink is free and open source under the MIT license since 1.2.0. This setting is ignored and will be removed.")]
    public string? LicenseKey { get; set; }

    /// <summary>
    /// Both sides: offer or accept <c>no-crc</c> (spec section 3.3). Only takes effect on TLS connections.
    /// </summary>
    public bool AllowNoCrc { get; set; } = true;

    /// <summary>
    /// Master: send the precise rejection code (<c>unknown-node</c>, <c>node-disabled</c>) to a node whose Hello is
    /// refused. Off by default: the node then receives <c>invalid-credentials</c> for all three, so an unauthenticated
    /// peer cannot find out which NodeIds exist (spec section 11.1). The log and the
    /// <c>lunalink.master.hello_rejected</c> metric always carry the precise code.
    /// </summary>
    public bool DetailedRejectReasons { get; set; }

    /// <summary>Both sides: enable TCP keepalive on the socket as a second liveness safety net.</summary>
    public bool EnableTcpKeepAlive { get; set; } = true;

    /// <summary>Largest encoded array or blob value (spec section 5.3).</summary>
    public int MaxArrayValueBytes { get; set; } = 1024 * 1024;

    // ── Server (Master mode) ──────────────────────────────────────────────
    public string? CertificatePath { get; set; }
    public string? CertificatePassword { get; set; }

    /// <summary>Server: how nodes authenticate (spec section 11.1). <see cref="LunaLinkAuthMode.Shared"/> is the legacy mode.</summary>
    public LunaLinkAuthMode AuthMode { get; set; } = LunaLinkAuthMode.Shared;

    /// <summary>Server: JSON node registry file used by <see cref="LunaLinkFileNodeRegistry"/> for PerNode and Certificate modes.</summary>
    public string? NodeRegistryPath { get; set; }

    /// <summary>Server: what to do with values for tags a node does not own (spec section 11.2).</summary>
    public LunaLinkUnauthorizedTagMode UnauthorizedTagMode { get; set; } = LunaLinkUnauthorizedTagMode.Log;

    /// <summary>
    /// Server: PEM or DER file of the CA that issues node certificates. When set, client certificates are
    /// validated against this CA only.
    /// </summary>
    public string? ClientCertificateAuthorityPath { get; set; }

    /// <summary>Server: heartbeat interval sent to nodes in HelloAck.</summary>
    public int HeartbeatIntervalSeconds { get; set; } = 5;

    /// <summary>Server: a session that sends nothing for this many heartbeat intervals is closed (spec section 6.6). 0 disables.</summary>
    public int HeartbeatMissLimit { get; set; } = 3;

    /// <summary>Server: clock difference that raises <see cref="ILunaLinkServerCallback.OnClockSkewAsync"/>. 0 disables.</summary>
    public int ClockSkewThresholdSeconds { get; set; } = 5;

    /// <summary>Server: mark values of a node with a skewed clock as <see cref="LunaLinkQuality.Uncertain"/>.</summary>
    public bool MarkClockSkewedValuesUncertain { get; set; } = false;

    /// <summary>Server: unauthenticated connections allowed per remote IP before the oldest is closed (spec section 6.7).</summary>
    public int MaxUnauthenticatedConnectionsPerIp { get; set; } = 32;

    /// <summary>Server: unauthenticated connections allowed in total before the oldest is closed.</summary>
    public int MaxUnauthenticatedConnections { get; set; } = 512;

    /// <summary>Server: failed Hello attempts per IP within <see cref="FailedHelloWindowSeconds"/> before a lockout.</summary>
    public int FailedHelloLimit { get; set; } = 5;

    public int FailedHelloWindowSeconds { get; set; } = 60;

    /// <summary>
    /// Server: forward values received from a node to other nodes that subscribed to them and negotiated
    /// <c>master-delta</c> (spec section 7.3).
    /// </summary>
    public bool ForwardSubscribedValues { get; set; } = true;

    /// <summary>Server: the largest delivery window granted to a node (spec section 8.1).</summary>
    public int MaxDeliveryWindow { get; set; } = 64;

    /// <summary>
    /// Server: path of the SQLite inbox. Point several masters at the same file (or supply a shared
    /// <see cref="ILunaLinkInboxStore"/>) for failover (spec section 8.8). Default: <c>master-inbox.db</c> in the data directory.
    /// </summary>
    public string? InboxPath { get; set; }

    /// <summary>Server: take a lease per NodeId in the inbox store, so only one master of a failover pair serves a node.</summary>
    public bool EnableFailoverLeases { get; set; } = false;

    /// <summary>Server: identity of this master in leases. Default: machine name and process id.</summary>
    public string? MasterId { get; set; }

    /// <summary>Server: lease lifetime; renewed with every heartbeat.</summary>
    public int LeaseSeconds { get; set; } = 15;

    // ── Client (Node mode) ────────────────────────────────────────────────
    public string? MasterHost { get; set; }

    /// <summary>
    /// Node: ordered list of master endpoints (<c>host</c> or <c>host:port</c>) for failover (spec section 8.8).
    /// When empty, <see cref="MasterHost"/> and <see cref="Port"/> are used.
    /// </summary>
    public string[] MasterEndpoints { get; set; } = [];

    public string NodeId { get; set; } = "";
    public string? CommandStatePath { get; set; }
    public string NodeName { get; set; } = Environment.MachineName;
    public int ReconnectDelaySeconds { get; set; } = 5;
    public int AckTimeoutSeconds { get; set; } = 5;

    /// <summary>
    /// Node: when false, asks the master never to send compressed frames (<c>no-compression</c>).
    /// Requires a master that supports capability negotiation.
    /// </summary>
    public bool AcceptCompressedFrames { get; set; } = true;

    /// <summary>Node: offer the portable <c>lz4-block</c> compression container (spec section 4.2.1).</summary>
    public bool UseLz4Block { get; set; } = true;

    /// <summary>Node: number of unacknowledged batches offered as <c>window=&lt;n&gt;</c> (spec section 8.1). 1 means stop-and-wait.</summary>
    public int DeliveryWindow { get; set; } = 16;

    /// <summary>Node: apply master to node <c>TagDelta</c> values (<c>master-delta</c>).</summary>
    public bool AcceptMasterDeltas { get; set; } = true;

    /// <summary>
    /// Node: largest payload this node accepts. Values below the protocol maximum are sent to the
    /// master as <c>max-payload=&lt;bytes&gt;</c>; minimum 512.
    /// </summary>
    public int MaxReceivePayloadBytes { get; set; } = LunaLinkFrame.MaxPayloadSize;
    public int MaxRetryDelaySeconds { get; set; } = 60;
    public int OutboxReplayCollapseThreshold { get; set; } = 1_024;
    public long OutboxMaxBytes { get; set; } = 512L * 1024 * 1024;
    public int OutboxRetentionDays { get; set; } = 7;
    public LunaLinkHistorySyncMode HistorySyncMode { get; set; } = LunaLinkHistorySyncMode.Parallel;
    public int HistoryBatchSize { get; set; } = 2_000;
    public int HistoryBatchDelayMilliseconds { get; set; } = 100;
    public string? HistorySyncStatePath { get; set; }
    public bool ValidateServerCertificate { get; set; } = true;

    /// <summary>
    /// Node: optional SHA-256 (hex) of the master certificate. When set, the certificate must match it
    /// in addition to normal validation (certificate pinning).
    /// </summary>
    public string? PinnedServerCertificateSha256 { get; set; }
    public string? ClientCertificatePath { get; set; }
    public string? ClientCertificatePassword { get; set; }

    /// <summary>Node: outbox depth above which the node health check reports degraded.</summary>
    public long HealthOutboxBatchThreshold { get; set; } = 1_000;

    // Resolved at runtime (not from config directly)
    public X509Certificate2? Certificate { get; set; }
    public X509Certificate2? ClientCertificate { get; set; }
    public X509Certificate2? ClientCertificateAuthority { get; set; }

    public void LoadCertificates()
    {
        if (!string.IsNullOrEmpty(CertificatePath))
            Certificate = X509CertificateLoader.LoadPkcs12FromFile(CertificatePath, CertificatePassword);

        if (!string.IsNullOrEmpty(ClientCertificatePath))
            ClientCertificate = X509CertificateLoader.LoadPkcs12FromFile(ClientCertificatePath, ClientCertificatePassword);

        if (!string.IsNullOrEmpty(ClientCertificateAuthorityPath))
            ClientCertificateAuthority = X509CertificateLoader.LoadCertificateFromFile(ClientCertificateAuthorityPath);
    }

    /// <summary>The master endpoints to try, in order.</summary>
    internal (string Host, int Port)[] ResolveMasterEndpoints()
    {
        if (MasterEndpoints is { Length: > 0 })
        {
            return MasterEndpoints.Where(e => !string.IsNullOrWhiteSpace(e)).Select(e =>
            {
                var text = e.Trim();
                var colon = text.LastIndexOf(':');
                // host:port, but not a bare IPv6 address
                if (colon > 0 && text.IndexOf(':') == colon && int.TryParse(text[(colon + 1)..], out var port))
                    return (text[..colon], port);
                if (text.StartsWith('[') && text.Contains("]:") &&
                    int.TryParse(text[(text.LastIndexOf("]:", StringComparison.Ordinal) + 2)..], out var p6))
                    return (text[1..text.LastIndexOf(']')], p6);
                return (text, Port);
            }).ToArray();
        }
        return [(MasterHost ?? "localhost", Port)];
    }
}

public enum LunaLinkHistorySyncMode
{
    Discard = 0,
    Full = 1,
    Parallel = 2
}
