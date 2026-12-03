namespace LunaLink.OpcUa;

/// <summary>A message security policy and mode the OPC UA server offers to clients.</summary>
public enum LunaLinkOpcUaSecurity
{
    /// <summary>Basic256Sha256, signed and encrypted.</summary>
    Basic256Sha256SignAndEncrypt = 0,
    /// <summary>Basic256Sha256, signed only.</summary>
    Basic256Sha256Sign = 1,
    /// <summary>Aes128_Sha256_RsaOaep, signed and encrypted.</summary>
    Aes128Sha256RsaOaepSignAndEncrypt = 2,
    /// <summary>Aes256_Sha256_RsaPss, signed and encrypted.</summary>
    Aes256Sha256RsaPssSignAndEncrypt = 3
}

/// <summary>Settings of the LunaLink OPC UA server facade.</summary>
public sealed class LunaLinkOpcUaOptions
{
    /// <summary>Application name shown to clients.</summary>
    public string ApplicationName { get; set; } = "LunaLink OPC UA Server";

    /// <summary>
    /// Application URI. Must match the URI in the application certificate. Default is
    /// <c>urn:{machine name}:LunaSoft:LunaLink</c>.
    /// </summary>
    public string? ApplicationUri { get; set; }

    /// <summary>TCP port used when <see cref="EndpointUrl"/> is not set. Default 4840 (the OPC UA standard port).</summary>
    public int Port { get; set; } = 4840;

    /// <summary>
    /// Full endpoint URL, for example <c>opc.tcp://0.0.0.0:4840/LunaLink</c>. When null the server listens on all
    /// interfaces at <see cref="Port"/> with the path <c>/LunaLink</c>.
    /// </summary>
    public string? EndpointUrl { get; set; }

    /// <summary>
    /// Security policies offered to clients. Default: Basic256Sha256 and Aes256_Sha256_RsaPss, both signed and encrypted.
    /// </summary>
    public IList<LunaLinkOpcUaSecurity> SecurityPolicies { get; set; } = new List<LunaLinkOpcUaSecurity>
    {
        LunaLinkOpcUaSecurity.Basic256Sha256SignAndEncrypt,
        LunaLinkOpcUaSecurity.Aes256Sha256RsaPssSignAndEncrypt
    };

    /// <summary>
    /// Also offer an endpoint without signing or encryption (SecurityPolicy None). Off by default: with None, anyone
    /// who can reach the port can read and, if writes are enabled, write values. Enable only on trusted networks or for tests.
    /// </summary>
    public bool AllowSecurityNone { get; set; }

    /// <summary>
    /// Folder of the certificate stores (<c>own</c>, <c>trusted</c>, <c>issuer</c>, <c>rejected</c>). Default is
    /// <c>LunaLink/OpcUa/pki</c> under the local application data folder.
    /// </summary>
    public string? PkiPath { get; set; }

    /// <summary>Create a self-signed application certificate when none exists. If false, the certificate must already be in <c>own</c>.</summary>
    public bool AutoCreateCertificate { get; set; } = true;

    /// <summary>Subject of the self-signed application certificate. Default <c>CN={ApplicationName}, O=LunaSoft, DC={machine name}</c>.</summary>
    public string? CertificateSubject { get; set; }

    /// <summary>Lifetime of an auto-created certificate in months.</summary>
    public int CertificateLifetimeMonths { get; set; } = 60;

    /// <summary>
    /// Trust every client certificate without operator approval. Off by default: copy the client certificate from
    /// <c>pki/rejected</c> to <c>pki/trusted</c> to trust a client.
    /// </summary>
    public bool AutoAcceptUntrustedClientCertificates { get; set; }

    /// <summary>Accept sessions without user credentials. Default true; set false and configure <see cref="Users"/> to require a login.</summary>
    public bool AllowAnonymous { get; set; } = true;

    /// <summary>User name to password. When not empty, clients may log in with these accounts (UserName token).</summary>
    public IDictionary<string, string> Users { get; set; } = new Dictionary<string, string>();

    /// <summary>
    /// Let OPC UA clients write tags the node declares writable. When false every variable is read-only,
    /// whatever the node says.
    /// </summary>
    public bool EnableWrites { get; set; } = true;

    /// <summary>Name of the folder under Objects that holds all nodes. Default <c>LunaLink</c>.</summary>
    public string RootFolderName { get; set; } = "LunaLink";

    /// <summary>Minimum gap between attempts to discover the tags of a node after a failure (retried on the next heartbeat).</summary>
    public TimeSpan DiscoveryRetryInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Longest time a client write waits for the node to confirm. The library itself gives up after 5 seconds.</summary>
    public TimeSpan WriteTimeout { get; set; } = TimeSpan.FromSeconds(10);

    internal string EffectiveEndpointUrl => EndpointUrl ?? $"opc.tcp://0.0.0.0:{Port}/LunaLink";

    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(RootFolderName)) throw new ArgumentException("RootFolderName must not be empty.", nameof(RootFolderName));
        if (EndpointUrl == null && (Port < 1 || Port > 65535)) throw new ArgumentOutOfRangeException(nameof(Port));
        if (!EffectiveEndpointUrl.StartsWith("opc.tcp://", StringComparison.OrdinalIgnoreCase))
            throw new ArgumentException("EndpointUrl must start with opc.tcp://.", nameof(EndpointUrl));
        if (SecurityPolicies.Count == 0 && !AllowSecurityNone)
            throw new InvalidOperationException("No security policy is configured. Add one to SecurityPolicies or set AllowSecurityNone.");
        if (!AllowAnonymous && Users.Count == 0)
            throw new InvalidOperationException("AllowAnonymous is false and no Users are configured: nobody could log in.");
    }
}
