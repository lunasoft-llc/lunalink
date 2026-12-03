using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Opc.Ua;
using Opc.Ua.Configuration;
using Opc.Ua.Server;

namespace LunaLink.OpcUa;

/// <summary>
/// An OPC UA server that publishes the tags of the nodes connected to a LunaLink master. Wire it to the master with
/// <see cref="Decorate"/> (or <c>AddLunaLinkOpcUa</c>), then call <see cref="StartAsync"/>.
/// </summary>
public sealed class LunaLinkOpcUaServer : IAsyncDisposable
{
    private readonly LunaLinkNodeTracker _tracker;
    private readonly LunaLinkOpcUaOptions _options;
    private readonly ILogger _logger;
    private readonly ConcurrentDictionary<string, Discovery> _discoveries = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stopping = new();
    private LunaLinkStandardServer? _server;
    private ApplicationInstance? _application;
    private volatile LunaLinkNodeManager? _nodeManager;

    private sealed class Discovery
    {
        public bool InProgress;
        public bool Done;
        public DateTime NextAttemptUtc;
    }

    public LunaLinkOpcUaServer(LunaLinkNodeTracker tracker, IOptions<LunaLinkOpcUaOptions> options, ILogger<LunaLinkOpcUaServer>? logger = null)
    {
        _tracker = tracker ?? throw new ArgumentNullException(nameof(tracker));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _options.Validate();
    }

    /// <summary>The endpoint URL clients connect to.</summary>
    public string EndpointUrl => _options.EffectiveEndpointUrl;

    /// <summary>True between a successful <see cref="StartAsync"/> and <see cref="StopAsync"/>.</summary>
    public bool IsRunning => _nodeManager != null;

    /// <summary>Wraps the application callback so values and node events also update the OPC UA address space. Every call is forwarded to <paramref name="inner"/> first.</summary>
    public ILunaLinkServerCallback Decorate(ILunaLinkServerCallback inner) => new LunaLinkOpcUaCallback(inner, this);

    public async Task StartAsync(CancellationToken ct = default)
    {
        if (_server != null) throw new InvalidOperationException("The OPC UA server is already started.");

        var telemetry = DefaultTelemetry.Create(_ => { });
        var config = await BuildConfigurationAsync(telemetry);
        var application = new ApplicationInstance(config, telemetry) { ApplicationName = _options.ApplicationName, ApplicationType = ApplicationType.Server };
        var hasCertificate = await application.CheckApplicationInstanceCertificatesAsync(true, (ushort)Math.Clamp(_options.CertificateLifetimeMonths, 1, 1200), ct);
        if (!hasCertificate)
            throw new InvalidOperationException("The OPC UA application certificate is missing or invalid. Enable AutoCreateCertificate or install a certificate in " + PkiRoot + ".");

        if (_options.AutoAcceptUntrustedClientCertificates)
            config.CertificateValidator.CertificateValidation += (_, e) =>
            {
                if (e.Error.StatusCode == StatusCodes.BadCertificateUntrusted) e.Accept = true;
            };

        var server = new LunaLinkStandardServer((s, c) => new LunaLinkNodeManager(s, c, _tracker, _options, _logger), _options, _logger);
        await application.StartAsync(server);
        _application = application;
        _server = server;
        _nodeManager = server.NodeManager;
        _logger.LogInformation("LunaLink OPC UA server listening on {Endpoint}.", EndpointUrl);

        // Nodes that connected before the OPC UA server started.
        foreach (var status in _tracker.GetAllNodeStatuses())
        {
            if (status.State != LunaLinkNodeConnectionState.Online) continue;
            _nodeManager!.SetNodeOnline(status.NodeId, status.NodeName, true, status.LastSeen.UtcDateTime);
            ScheduleDiscovery(status.NodeId);
        }
    }

    public Task StopAsync(CancellationToken ct = default)
    {
        _stopping.Cancel();
        _nodeManager = null;
        var server = _server;
        _server = null;
        if (server != null)
        {
            try { server.StopAsync().GetAwaiter().GetResult(); } catch (Exception ex) { _logger.LogWarning(ex, "LunaLink OPC UA server did not stop cleanly."); }
            server.Dispose();
        }
        _application = null;
        return Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _stopping.Dispose();
    }

    private string PkiRoot => _options.PkiPath ?? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink", "OpcUa", "pki");

    private async Task<ApplicationConfiguration> BuildConfigurationAsync(ITelemetryContext telemetry)
    {
        var pki = PkiRoot;
        var host = Utils.GetHostName();
        var uri = _options.ApplicationUri ?? $"urn:{host}:LunaSoft:LunaLink";
        var subject = _options.CertificateSubject ?? $"CN={_options.ApplicationName}, O=LunaSoft, DC={host}";

        var policies = new ServerSecurityPolicyCollection();
        if (_options.AllowSecurityNone)
            policies.Add(new ServerSecurityPolicy { SecurityMode = MessageSecurityMode.None, SecurityPolicyUri = SecurityPolicies.None });
        foreach (var p in _options.SecurityPolicies.Distinct())
        {
            var (mode, policyUri) = p switch
            {
                LunaLinkOpcUaSecurity.Basic256Sha256SignAndEncrypt => (MessageSecurityMode.SignAndEncrypt, SecurityPolicies.Basic256Sha256),
                LunaLinkOpcUaSecurity.Basic256Sha256Sign => (MessageSecurityMode.Sign, SecurityPolicies.Basic256Sha256),
                LunaLinkOpcUaSecurity.Aes128Sha256RsaOaepSignAndEncrypt => (MessageSecurityMode.SignAndEncrypt, SecurityPolicies.Aes128_Sha256_RsaOaep),
                LunaLinkOpcUaSecurity.Aes256Sha256RsaPssSignAndEncrypt => (MessageSecurityMode.SignAndEncrypt, SecurityPolicies.Aes256_Sha256_RsaPss),
                _ => throw new ArgumentOutOfRangeException(nameof(p))
            };
            policies.Add(new ServerSecurityPolicy { SecurityMode = mode, SecurityPolicyUri = policyUri });
        }

        var tokens = new UserTokenPolicyCollection();
        if (_options.AllowAnonymous) tokens.Add(new UserTokenPolicy(UserTokenType.Anonymous));
        if (_options.Users.Count > 0)
            tokens.Add(new UserTokenPolicy(UserTokenType.UserName) { SecurityPolicyUri = SecurityPolicies.Basic256Sha256 });

        var config = new ApplicationConfiguration(telemetry)
        {
            ApplicationName = _options.ApplicationName,
            ApplicationUri = uri,
            ProductUri = "urn:lunasoft:lunalink:opcua",
            ApplicationType = ApplicationType.Server,
            SecurityConfiguration = new SecurityConfiguration
            {
                ApplicationCertificate = new CertificateIdentifier
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pki, "own"),
                    SubjectName = subject
                },
                TrustedPeerCertificates = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "trusted") },
                TrustedIssuerCertificates = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "issuer") },
                RejectedCertificateStore = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "rejected") },
                AutoAcceptUntrustedCertificates = false,
                AddAppCertToTrustedStore = false,
                RejectSHA1SignedCertificates = true,
                MinimumCertificateKeySize = 2048
            },
            TransportConfigurations = new TransportConfigurationCollection(),
            TransportQuotas = new TransportQuotas { OperationTimeout = 15000 },
            ServerConfiguration = new ServerConfiguration
            {
                BaseAddresses = { _options.EffectiveEndpointUrl },
                SecurityPolicies = policies,
                UserTokenPolicies = tokens,
                MinRequestThreadCount = 5,
                MaxRequestThreadCount = 100,
                MaxQueuedRequestCount = 200,
                DiagnosticsEnabled = false
            },
            DisableHiResClock = true
        };
        await config.ValidateAsync(ApplicationType.Server);
        return config;
    }

    // ---- events from the decorated callback ---------------------------------------------------------------------

    internal void OnHello(string nodeId, string nodeName)
    {
        var nm = _nodeManager;
        if (nm == null) return;
        var status = _tracker.GetNodeStatus(nodeId);
        var online = status == null || status.State == LunaLinkNodeConnectionState.Online;
        nm.SetNodeOnline(nodeId, string.IsNullOrEmpty(nodeName) ? status?.NodeName : nodeName, online, (status?.LastSeen ?? DateTimeOffset.UtcNow).UtcDateTime);
        if (online) ScheduleDiscovery(nodeId);
    }

    internal void OnPoints(string nodeId, IReadOnlyList<LunaLinkDataPoint> points) => _nodeManager?.ApplyPoints(nodeId, points);

    internal void OnHeartbeat(string nodeId) => _nodeManager?.TouchLastSeen(nodeId, DateTime.UtcNow);

    internal void OnDisconnected(string nodeId)
    {
        var nm = _nodeManager;
        if (nm == null) return;
        var status = _tracker.GetNodeStatus(nodeId);
        // A replaced connection reports its end after the new one registered: the node is still online then.
        if (status?.State == LunaLinkNodeConnectionState.Online) return;
        _discoveries.TryRemove(nodeId, out _);
        nm.SetNodeOnline(nodeId, status?.NodeName, false, (status?.LastSeen ?? DateTimeOffset.UtcNow).UtcDateTime);
    }

    private void ScheduleDiscovery(string nodeId)
    {
        var d = _discoveries.GetOrAdd(nodeId, _ => new Discovery());
        lock (d)
        {
            if (d.InProgress || d.Done || DateTime.UtcNow < d.NextAttemptUtc) return;
            d.InProgress = true;
        }
        _nodeManager?.BeginDiscovery(nodeId);
        // Must not run inline: the master's receive loop that called us has to stay free to read the browse response.
        _ = Task.Run(() => RunDiscoveryAsync(nodeId, d));
    }

    private async Task RunDiscoveryAsync(string nodeId, Discovery d)
    {
        var ct = _stopping.Token;
        Exception? last = null;
        try
        {
            for (var attempt = 0; attempt < 3 && !ct.IsCancellationRequested; attempt++)
            {
                try
                {
                    var tags = await _tracker.BrowseAsync(nodeId, null, 0, ct);
                    _nodeManager?.ApplyInventory(nodeId, tags);
                    lock (d) { d.Done = true; d.InProgress = false; }
                    _logger.LogInformation("LunaLink OPC UA: {Count} tags of node '{NodeId}' published.", tags.Count, nodeId);
                    return;
                }
                catch (NotSupportedException ex)
                {
                    // The node does not offer browse-v1: its tags appear as values arrive, named after the tag.
                    _logger.LogWarning("LunaLink OPC UA: node '{NodeId}' cannot be browsed ({Message}); tags are created from received values.", nodeId, ex.Message);
                    _nodeManager?.CompleteDiscovery(nodeId);
                    lock (d) { d.Done = true; d.InProgress = false; }
                    return;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
                catch (Exception ex)
                {
                    last = ex;
                    await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                }
            }
        }
        catch (OperationCanceledException) { }
        _logger.LogWarning(last, "LunaLink OPC UA: tags of node '{NodeId}' could not be discovered; will retry.", nodeId);
        _nodeManager?.CompleteDiscovery(nodeId);
        lock (d)
        {
            d.InProgress = false;
            d.NextAttemptUtc = DateTime.UtcNow + _options.DiscoveryRetryInterval;
        }
    }

    // ---- server ---------------------------------------------------------------------------------------------------

    private sealed class LunaLinkStandardServer : StandardServer
    {
        private readonly Func<IServerInternal, ApplicationConfiguration, LunaLinkNodeManager> _factory;
        private readonly LunaLinkOpcUaOptions _options;
        private readonly ILogger _logger;

        public LunaLinkStandardServer(Func<IServerInternal, ApplicationConfiguration, LunaLinkNodeManager> factory, LunaLinkOpcUaOptions options, ILogger logger)
        {
            _factory = factory;
            _options = options;
            _logger = logger;
        }

        public LunaLinkNodeManager? NodeManager { get; private set; }

        protected override MasterNodeManager CreateMasterNodeManager(IServerInternal server, ApplicationConfiguration configuration)
        {
            NodeManager = _factory(server, configuration);
            return new MasterNodeManager(server, configuration, null, new INodeManager[] { NodeManager });
        }

        protected override ServerProperties LoadServerProperties() => new()
        {
            ManufacturerName = "LunaSoft",
            ProductName = "LunaLink OPC UA Server",
            ProductUri = "urn:lunasoft:lunalink:opcua",
            SoftwareVersion = typeof(LunaLinkOpcUaServer).Assembly.GetName().Version?.ToString() ?? "2.0.0",
            BuildNumber = "1",
            BuildDate = DateTime.UtcNow
        };

        protected override void OnServerStarted(IServerInternal server)
        {
            base.OnServerStarted(server);
            server.SessionManager.ImpersonateUser += OnImpersonateUser;
        }

        private void OnImpersonateUser(ISession session, ImpersonateEventArgs args)
        {
            switch (args.NewIdentity)
            {
                case AnonymousIdentityToken:
                    if (!_options.AllowAnonymous)
                        throw ServiceResultException.Create(StatusCodes.BadIdentityTokenRejected, "Anonymous sessions are not allowed.");
                    args.Identity = new UserIdentity();
                    break;
                case UserNameIdentityToken user:
                    if (_options.Users.TryGetValue(user.UserName ?? "", out var password) && PasswordsEqual(password, user.DecryptedPassword == null ? null : Encoding.UTF8.GetString(user.DecryptedPassword)))
                    {
                        args.Identity = new UserIdentity(user);
                        break;
                    }
                    _logger.LogWarning("LunaLink OPC UA: login of '{User}' refused.", user.UserName);
                    throw ServiceResultException.Create(StatusCodes.BadUserAccessDenied, "User name or password is wrong.");
                default:
                    throw ServiceResultException.Create(StatusCodes.BadIdentityTokenRejected, "This identity token type is not accepted.");
            }
        }

        private static bool PasswordsEqual(string expected, string? supplied)
        {
            var a = SHA256.HashData(Encoding.UTF8.GetBytes(expected));
            var b = SHA256.HashData(Encoding.UTF8.GetBytes(supplied ?? ""));
            return CryptographicOperations.FixedTimeEquals(a, b);
        }
    }
}
