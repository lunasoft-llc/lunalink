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

    // Server (Master mode) options
    public string? CertificatePath { get; set; }
    public string? CertificatePassword { get; set; }

    // Client (Node mode) options
    public string? MasterHost { get; set; }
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
    public string? ClientCertificatePath { get; set; }
    public string? ClientCertificatePassword { get; set; }

    public bool IsChaosMode { get; set; } = false;

    // Resolved at runtime (not from config directly)
    public X509Certificate2? Certificate { get; set; }
    public X509Certificate2? ClientCertificate { get; set; }

    public void LoadCertificates()
    {
        if (!string.IsNullOrEmpty(CertificatePath))
            Certificate = X509CertificateLoader.LoadPkcs12FromFile(CertificatePath, CertificatePassword);

        if (!string.IsNullOrEmpty(ClientCertificatePath))
            ClientCertificate = X509CertificateLoader.LoadPkcs12FromFile(ClientCertificatePath, ClientCertificatePassword);
    }
}

public enum LunaLinkHistorySyncMode
{
    Discard = 0,
    Full = 1,
    Parallel = 2
}
