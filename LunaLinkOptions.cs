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
    public int Port { get; set; } = 7777;
    public bool UseTls { get; set; } = false;
    public string? AuthToken { get; set; }
    public bool ClientCertificateRequired { get; set; } = false;

    // Licensing Options
    public string? LicenseKey { get; set; }
    public string? LicenseServerUrl { get; set; } = "https://lunasoft.az";
    public string? LicenseProductId { get; set; } = "lunalink";

    // Server (Master mode) options
    public string? CertificatePath { get; set; }
    public string? CertificatePassword { get; set; }

    // Client (Node mode) options
    public string? MasterHost { get; set; }
    public string NodeId { get; set; } = Guid.NewGuid().ToString();
    public string NodeName { get; set; } = Environment.MachineName;
    public int ReconnectDelaySeconds { get; set; } = 5;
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
