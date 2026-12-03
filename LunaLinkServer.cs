using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;
using System.Linq;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LunaLink;

/// <summary>
/// LunaLink Master Server: listens on TCP port 7788 for incoming Node connections.
/// Runs as a BackgroundService.
/// </summary>
public sealed class LunaLinkServer : BackgroundService
{
    private readonly ILogger<LunaLinkServer> _logger;
    private readonly LunaLinkOptions _options;
    private readonly LunaLinkNodeTracker _nodeTracker;
    private readonly ILunaLinkServerCallback _callback;
    private readonly ILunaLinkNodeRegistry? _registry;
    private readonly ILunaLinkInboxStore _inbox;
    private readonly bool _ownsInbox;
    private readonly LunaLinkPreAuthGuard _guard;
    private readonly string _masterId;
    private TcpListener? _listener;
    private volatile bool _stopping;

    public LunaLinkServer(
        ILogger<LunaLinkServer> logger,
        IOptions<LunaLinkOptions> options,
        LunaLinkNodeTracker nodeTracker,
        ILunaLinkServerCallback callback,
        ILunaLinkNodeRegistry? registry = null,
        ILunaLinkInboxStore? inboxStore = null)
    {
        _logger = logger;
        _options = options.Value;
        _nodeTracker = nodeTracker;
        _callback = callback;
        _registry = registry ?? (!string.IsNullOrWhiteSpace(_options.NodeRegistryPath)
            ? new LunaLinkFileNodeRegistry(_options.NodeRegistryPath!)
            : null);
        _ownsInbox = inboxStore == null;
        _inbox = inboxStore ?? new LunaLinkSqliteInboxStore(_options.InboxPath);
        _guard = new LunaLinkPreAuthGuard(_options);
        _masterId = string.IsNullOrWhiteSpace(_options.MasterId)
            ? $"{Environment.MachineName}:{Environment.ProcessId}:{Guid.NewGuid():N}"
            : _options.MasterId!;
    }

    /// <summary>True while the server accepts connections.</summary>
    public bool IsListening { get; private set; }

    /// <summary>The inbox store this master uses.</summary>
    public ILunaLinkInboxStore InboxStore => _inbox;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Certificates configured by path (appsettings) are loaded here; objects set in code win.
        if ((_options.Certificate == null && !string.IsNullOrEmpty(_options.CertificatePath)) ||
            (_options.ClientCertificateAuthority == null && !string.IsNullOrEmpty(_options.ClientCertificateAuthorityPath)))
        {
            var certificate = _options.Certificate;
            var authority = _options.ClientCertificateAuthority;
            _options.LoadCertificates();
            _options.Certificate = certificate ?? _options.Certificate;
            _options.ClientCertificateAuthority = authority ?? _options.ClientCertificateAuthority;
        }
        if (_options.AuthMode != LunaLinkAuthMode.Shared && _registry == null && _options.AuthMode == LunaLinkAuthMode.PerNode)
            throw new InvalidOperationException("LunaLink AuthMode PerNode requires a node registry (NodeRegistryPath or an ILunaLinkNodeRegistry).");
        if (_options.AuthMode == LunaLinkAuthMode.Certificate && _options.ClientCertificateAuthority == null)
            throw new InvalidOperationException(
                "LunaLink AuthMode Certificate requires ClientCertificateAuthorityPath: trusting every publicly issued certificate would let anyone name a node.");
        if (_options.AuthMode == LunaLinkAuthMode.Certificate && !_options.UseTls)
            throw new InvalidOperationException("LunaLink AuthMode Certificate requires UseTls.");
        if (_options.AuthMode == LunaLinkAuthMode.Shared && string.IsNullOrEmpty(_options.AuthToken))
            _logger.LogError("LunaLink: No AuthToken is set, so this master accepts every node under any NodeId. Set AuthToken or use AuthMode PerNode.");
        if (!_options.UseTls)
            _logger.LogWarning("LunaLink: TLS is off. Tokens and data travel in plain text; enable UseTls outside trusted networks.");

        await _inbox.InitializeAsync(stoppingToken);
        _listener = new TcpListener(IPAddress.Any, _options.Port);
        try
        {
            _listener.Start();
        }
        catch (SocketException ex)
        {
            // Without a generic host nobody observes this task, so say it here: the master is not running.
            _logger.LogCritical(ex, "LunaLink: Cannot listen on port {Port} ({Error}). The master is not running.", _options.Port, ex.SocketErrorCode);
            throw;
        }
        IsListening = true;
        _logger.LogInformation("LunaLink Server listening on port {Port} (auth mode {AuthMode})", _options.Port, _options.AuthMode);

        var monitor = Task.Run(() => LivenessMonitorAsync(stoppingToken), stoppingToken);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var tcpClient = await _listener.AcceptTcpClientAsync(stoppingToken);
                _ = Task.Run(() => HandleClientAsync(tcpClient, stoppingToken), stoppingToken);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            IsListening = false;
            _listener.Stop();
            try { await monitor.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing); } catch { }
            _logger.LogInformation("LunaLink Server stopped.");
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopping = true;
        foreach (var node in _nodeTracker.GetAllNodes())
        {
            try
            {
                await node.Connection.SendErrorAndCloseAsync(LunaLinkErrorCode.ShuttingDown, "Master is stopping.",
                    LunaLinkDisconnectReason.ServerStopping);
            }
            catch (Exception ex) { _logger.LogDebug(ex, "LunaLink: closing node {NodeId} on stop failed.", node.NodeId); }
        }
        await base.StopAsync(cancellationToken);
        if (_ownsInbox && _inbox is IAsyncDisposable d) await d.DisposeAsync();
    }

    /// <summary>Number of client connections currently being served.</summary>
    internal int ActiveConnectionCount => Volatile.Read(ref _activeConnections);
    private int _activeConnections;

    /// <summary>Number of connections that have not authenticated yet.</summary>
    internal int UnauthenticatedConnectionCount => _guard.PendingCount;

    /// <summary>Checks that the inbox can be read and written (health check).</summary>
    internal async Task<bool> ProbeInboxAsync(CancellationToken ct)
    {
        try
        {
            const string probe = "__lunalink_health__";
            await _inbox.CommitAsync(probe, 1, ct);
            return await _inbox.GetLastProcessedAsync(probe, ct) != null;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "LunaLink: inbox health probe failed.");
            return false;
        }
    }

    // Spec section 6.6: close sessions that stay silent for too long.
    private async Task LivenessMonitorAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (_options.HeartbeatMissLimit <= 0) continue;
            var limit = TimeSpan.FromSeconds(Math.Max(1, _options.HeartbeatIntervalSeconds) * _options.HeartbeatMissLimit);
            var now = DateTimeOffset.UtcNow;
            foreach (var node in _nodeTracker.GetAllNodes())
            {
                var conn = node.Connection;
                if (!conn.IsAlive || now - conn.LastReceivedAt <= limit) continue;
                _logger.LogWarning("LunaLink: Node '{NodeId}' sent nothing for {Seconds:F0}s; closing the session (heartbeat timeout).",
                    node.NodeId, (now - conn.LastReceivedAt).TotalSeconds);
                _ = conn.SendErrorAndCloseAsync(LunaLinkErrorCode.HeartbeatTimeout,
                    $"No frame received for {limit.TotalSeconds:F0} s.", LunaLinkDisconnectReason.HeartbeatTimeout);
            }
        }
    }

    private void ConfigureSocket(TcpClient tcpClient)
    {
        if (!_options.EnableTcpKeepAlive) return;
        try
        {
            var s = tcpClient.Client;
            s.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            s.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 10);
            s.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 5);
            s.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
        }
        catch (Exception ex) { _logger.LogDebug(ex, "LunaLink: TCP keepalive could not be enabled."); }
    }

    private async Task HandleClientAsync(TcpClient tcpClient, CancellationToken ct)
    {
        Interlocked.Increment(ref _activeConnections);
        var remote = tcpClient.Client.RemoteEndPoint?.ToString() ?? "unknown";
        var ip = LunaLinkPreAuthGuard.IpOf(remote);
        _logger.LogDebug("LunaLink: Incoming connection from {Remote}", remote);

        LunaLinkConnection? conn = null;
        var handshakeTimeout = TimeSpan.FromSeconds(Math.Max(1, _options.HandshakeTimeoutSeconds));
        try
        {
            ConfigureSocket(tcpClient);
            if (_guard.IsLockedOut(ip, out var remaining))
            {
                _logger.LogWarning("LunaLink [{Remote}]: Rejected: IP is locked out for {Seconds:F0}s after failed Hello attempts.",
                    remote, remaining.TotalSeconds);
                LunaLinkTelemetry.HelloRejected.Add(1, new KeyValuePair<string, object?>("reason", "rate-limited"));
                if (!_options.UseTls)
                {
                    // Plain TCP: tell the peer why. With TLS the master closes without paying for a handshake.
                    conn = new LunaLinkConnection(tcpClient.GetStream(), remote, _logger);
                    conn.Start();
                    await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.RateLimited,
                        $"Too many failed Hello attempts; retry in {Math.Ceiling(remaining.TotalSeconds)} s.");
                }
                return;
            }

            // Spec section 6.7: the socket counts against the pre-authentication limits from the moment it is
            // accepted, so peers stalling in the TLS handshake are limited too. The oldest make room.
            EvictAll(_guard.Admit(ip, tcpClient, () =>
            {
                tcpClient.Dispose();
                return Task.CompletedTask;
            }));

            Stream stream = tcpClient.GetStream();
            X509Certificate2? remoteCert = null;

            // TLS upgrade (optional)
            if (_options.UseTls)
            {
                if (_options.Certificate == null)
                    throw new InvalidOperationException("TLS is enabled but no LunaLink server certificate is configured.");

                var sslStream = new SslStream(stream, false, ValidateClientCertificate);
                using var tlsTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                tlsTimeout.CancelAfter(handshakeTimeout);
                await sslStream.AuthenticateAsServerAsync(
                    new SslServerAuthenticationOptions
                    {
                        ServerCertificate = _options.Certificate,
                        ClientCertificateRequired = _options.ClientCertificateRequired || _options.AuthMode == LunaLinkAuthMode.Certificate,
                        EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13
                    }, tlsTimeout.Token);
                if (sslStream.RemoteCertificate != null)
                    remoteCert = sslStream.RemoteCertificate as X509Certificate2 ?? X509CertificateLoader.LoadCertificate(sslStream.RemoteCertificate.GetRawCertData());
                stream = sslStream;
            }

            conn = new LunaLinkConnection(stream, remote, _logger)
            {
                IsTls = _options.UseTls,
                RemoteCertificate = remoteCert,
                // Until Hello succeeds only small, uncompressed frames are accepted (spec section 6.7).
                MaxReceivePayloadBytes = PreAuthMaxPayloadBytes,
                MaxDecodedBytes = PreAuthMaxPayloadBytes
            };
            var connection = conn;
            connection.FrameReceived += frame => OnFrameReceived(connection, frame, ct);
            connection.Disconnected += () => OnConnectionClosed(connection);

            if (!_guard.Rekey(tcpClient, connection, () =>
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Closing unauthenticated connection to make room (pre-authentication limit).",
                        connection.RemoteEndpoint);
                    return connection.SendErrorAndCloseAsync(LunaLinkErrorCode.RateLimited, "Too many unauthenticated connections.");
                }))
                return; // evicted while its TLS handshake ran
            connection.Start();

            // A peer that never completes Hello is dropped instead of holding the socket forever.
            var first = await Task.WhenAny(connection.Completion, Task.Delay(handshakeTimeout, ct));
            if (first != connection.Completion && !ct.IsCancellationRequested && connection.NodeId == null)
            {
                _logger.LogWarning("LunaLink [{Remote}]: No valid Hello within {Timeout}s. Disconnecting.",
                    remote, handshakeTimeout.TotalSeconds);
                await connection.CloseAsync(TimeSpan.Zero);
            }

            // Serve until the connection drops or the server stops.
            await connection.Completion.WaitAsync(ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "LunaLink [{Remote}]: Connection setup failed.", remote);
        }
        finally
        {
            _guard.Release(tcpClient);
            if (conn != null)
            {
                _guard.Release(conn);
                await conn.DisposeAsync();
            }
            tcpClient.Dispose();
            Interlocked.Decrement(ref _activeConnections);
        }
    }

    /// <summary>Most tags one node may subscribe to.</summary>
    internal const int MaxSubscriptions = 10_000;

    private bool MayRead(string nodeId, LunaLinkNodeEntry entry, Guid tagId)
    {
        var owner = _nodeTracker.GetTagOwner(tagId);
        if (owner == nodeId) return true;
        if (entry.OwnedTags.Any(p => Guid.TryParse(p, out var g) && g == tagId)) return true;
        foreach (var pattern in entry.ReadableTags)
        {
            if (pattern == "*") return true;
            if (Guid.TryParse(pattern, out var g) && g == tagId) return true;
            if (owner != null && pattern.StartsWith("node:", StringComparison.Ordinal) &&
                string.Equals(pattern[5..], owner, StringComparison.Ordinal)) return true;
        }
        return false;
    }

    /// <summary>Largest frame payload accepted before Hello succeeds. A Hello is far smaller.</summary>
    internal const int PreAuthMaxPayloadBytes = 64 * 1024;

    private void EvictAll(List<(object Key, Func<Task> Evict)> evictions)
    {
        foreach (var (_, evict) in evictions)
        {
            try { _ = evict(); }
            catch (Exception ex) { _logger.LogDebug(ex, "LunaLink: evicting an unauthenticated connection failed."); }
        }
    }

    private async Task OnFrameReceived(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        try
        {
            // Until a node has completed Hello (and passed authentication) it may only
            // introduce itself or ping. Everything else ends the connection (spec section 6.2).
            if (conn.NodeId == null &&
                frame.MessageType is not (LunaLinkMessageType.Hello or LunaLinkMessageType.Ping))
            {
                _logger.LogWarning("LunaLink [{Remote}]: {Type} received before Hello. Disconnecting.",
                    conn.RemoteEndpoint, frame.MessageType);
                await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.NotAuthenticated,
                    $"{frame.MessageType} is not allowed before a successful Hello.");
                return;
            }

            switch (frame.MessageType)
            {
                case LunaLinkMessageType.Hello:
                    if (conn.NodeId != null)
                    {
                        _logger.LogWarning("LunaLink [{Remote}]: Ignoring a second Hello on an established session.", conn.RemoteEndpoint);
                        break;
                    }
                    await HandleHello(conn, frame, ct);
                    break;

                case LunaLinkMessageType.TagDelta:
                    await HandleTagDelta(conn, frame, ct);
                    break;

                case LunaLinkMessageType.HistoryBatch:
                    await HandleHistoryBatch(conn, frame, ct);
                    break;

                case LunaLinkMessageType.Heartbeat:
                    await HandleHeartbeat(conn, frame, ct);
                    break;

                case LunaLinkMessageType.SnapshotReq:
                    await HandleSnapshotReq(conn, frame, ct);
                    break;

                case LunaLinkMessageType.Subscribe:
                    HandleSubscribe(conn, frame);
                    break;

                case LunaLinkMessageType.TagWriteAck:
                    var writeAck = conn.Decode<TagWriteAckMessage>(frame);
                    _logger.LogDebug("LunaLink: Write ack seq={Seq} success={Ok} error={Err}",
                        writeAck.SeqRef, writeAck.Success, writeAck.ErrorMessage);
                    _nodeTracker.ResolveWriteAck(conn.NodeId!, writeAck);
                    break;

                case LunaLinkMessageType.BrowseResp:
                    _nodeTracker.ResolveBrowse(conn.Decode<BrowseRespMessage>(frame));
                    break;

                case LunaLinkMessageType.Goodbye:
                    var bye = conn.Decode<GoodbyeMessage>(frame);
                    _logger.LogInformation("LunaLink: Node '{NodeId}' said goodbye ({Reason}).", conn.NodeId, bye.Reason ?? "no reason");
                    conn.SetCloseReason(LunaLinkDisconnectReason.Goodbye);
                    await conn.CloseAsync(TimeSpan.Zero);
                    break;

                case LunaLinkMessageType.Error:
                    var error = conn.Decode<ErrorMessage>(frame);
                    _logger.LogWarning("LunaLink [{Remote}]: Node reported error {Code}: {Message}", conn.RemoteEndpoint, error.Code, LogText(error.Message));
                    break;

                case LunaLinkMessageType.Ping:
                    await HandlePing(conn, frame, ct);
                    break;

                default:
                    _logger.LogWarning("LunaLink [{Remote}]: Unknown message type {Type}", conn.RemoteEndpoint, frame.MessageType);
                    break;
            }
        }
        catch (Exception ex) when (conn.NodeId == null && ex is MessagePack.MessagePackSerializationException or InvalidDataException)
        {
            // Before the session exists an undecodable frame is not retried by a well-behaved node:
            // close, and count it like a failed Hello (spec section 13).
            _logger.LogWarning("LunaLink [{Remote}]: Undecodable {Type} before Hello ({Message}). Disconnecting.",
                conn.RemoteEndpoint, frame.MessageType, ex.Message);
            _guard.RecordFailure(LunaLinkPreAuthGuard.IpOf(conn.RemoteEndpoint));
            await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.DecodeFailed, "Frame could not be decoded.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "LunaLink [{Remote}]: Error processing {Type}", conn.RemoteEndpoint, frame.MessageType);
        }
    }

    private void HandleSubscribe(LunaLinkConnection conn, LunaLinkFrame frame)
    {
        if (conn.NodeId == null) return;
        var sub = conn.Decode<SubscribeMessage>(frame);
        var tagGuids = sub.TagIds.Where(t => t is { Length: 16 }).Select(LunaLinkSerializer.BytesToGuid).Distinct().ToList();
        if (tagGuids.Count > MaxSubscriptions)
        {
            _logger.LogWarning("LunaLink: Node '{NodeId}' subscribed to {Count} tags; only the first {Max} are kept.", conn.NodeId, tagGuids.Count, MaxSubscriptions);
            tagGuids = tagGuids.Take(MaxSubscriptions).ToList();
        }
        // Spec section 11.2: with a registry entry a node reads only its own tags and those in ReadableTags.
        var entry = _nodeTracker.GetNode(conn.NodeId)?.Entry;
        if (entry != null)
        {
            var denied = tagGuids.Where(id => !MayRead(conn.NodeId, entry, id)).ToList();
            if (denied.Count > 0)
            {
                _logger.LogWarning("LunaLink: Node '{NodeId}' may not read {Count} of the tags it subscribed to; they are ignored.", conn.NodeId, denied.Count);
                tagGuids = tagGuids.Except(denied).ToList();
            }
        }
        _nodeTracker.RegisterSubscriptions(conn.NodeId, tagGuids);
    }

    // Spec section 7.1: NodeId is 1 to 128 characters without control characters, so it is safe in logs,
    // file names and database keys.
    internal static bool IsValidNodeId(string nodeId) =>
        nodeId.Length is >= 1 and <= 128 && !nodeId.Any(char.IsControl);

    private async Task HandleHello(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        using var activity = LunaLinkTelemetry.ActivitySource.StartActivity("lunalink.handshake", ActivityKind.Server);
        var ip = LunaLinkPreAuthGuard.IpOf(conn.RemoteEndpoint);

        if (Array.IndexOf(LunaLinkFrame.SupportedVersions, frame.Version) < 0)
        {
            await RejectAsync(conn, "unsupported-version", $"frame version {frame.Version} is not supported", null, ct);
            return;
        }

        var hello = conn.Decode<HelloMessage>(frame);
        activity?.SetTag("lunalink.node_id", hello.NodeId);

        if (string.IsNullOrWhiteSpace(hello.NodeId))
        {
            await RejectAsync(conn, "node-id-required", "Node identity is required.", hello, ct);
            return;
        }
        if (!IsValidNodeId(hello.NodeId))
        {
            await RejectAsync(conn, "node-id-required", "NodeId must be 1 to 128 printable characters.", hello, ct);
            return;
        }

        var (authCode, authText, entry) = await AuthenticateAsync(conn, hello, ct);
        if (authCode != null)
        {
            var lockout = _guard.RecordFailure(ip);
            if (lockout != null)
                _logger.LogWarning("LunaLink: {Ip} locked out for {Seconds:F0}s after repeated failed Hello attempts.", ip, lockout.Value.TotalSeconds);
            await RejectAsync(conn, authCode, authText, hello, ct);
            return;
        }

        if (!LunaLinkCapabilities.TryNegotiate(hello.Capabilities, conn.IsTls, _options.AllowNoCrc,
                _options.MaxDeliveryWindow, out var negotiated, out var acceptedCapabilities, out var capabilityError))
        {
            await RejectAsync(conn, "invalid-capability", capabilityError, hello, ct);
            return;
        }

        if (_options.EnableFailoverLeases &&
            !await _inbox.TryAcquireLeaseAsync(hello.NodeId, _masterId, TimeSpan.FromSeconds(Math.Max(1, _options.LeaseSeconds)), ct))
        {
            await RejectAsync(conn, "leased-by-other-master", "Another master serves this node.", hello, ct);
            return;
        }

        _guard.RecordSuccess(ip);
        _guard.Release(conn);
        conn.MaxReceivePayloadBytes = LunaLinkFrame.MaxPayloadSize;
        conn.MaxDecodedBytes = LunaLinkFrame.MaxPayloadSize;
        _logger.LogInformation("LunaLink: Node '{Name}' ({NodeId}) connected from {Remote}", LogText(hello.NodeName), LogText(hello.NodeId), conn.RemoteEndpoint);

        // Apply the node's limits before it is registered, so nothing (e.g. a broadcast) can
        // reach it in a form it cannot read.
        conn.PeerCapabilities = negotiated;
        conn.NodeId = hello.NodeId;
        _nodeTracker.RegisterConnection(hello.NodeId, hello.NodeName, conn, entry);

        // Notify callback (for DB upsert, heartbeat update, etc.)
        try
        {
            await _callback.OnNodeHelloAsync(hello.NodeId, hello.NodeName, conn.RemoteEndpoint, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "LunaLink Server callback error on Node Hello: {NodeId}", hello.NodeId);
        }

        if (!negotiated.AllowCompression || negotiated.MaxPayloadBytes < LunaLinkFrame.MaxPayloadSize)
            _logger.LogInformation(
                "LunaLink: Node '{NodeId}' negotiated compression={Compression}, max payload={MaxPayload} bytes.",
                hello.NodeId, negotiated.AllowCompression, negotiated.MaxPayloadBytes);

        // HelloAck is never compressed with the negotiated container (spec section 4.2.1).
        var (ackPayload, _) = LunaLinkSerializer.Serialize(new HelloAckMessage
        {
            AssignedNodeId = hello.NodeId,
            ServerTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            HeartbeatIntervalSeconds = Math.Max(1, _options.HeartbeatIntervalSeconds),
            Accepted = true,
            Capabilities = acceptedCapabilities,
            SupportedVersions = LunaLinkFrame.SupportedVersions
        }, new LunaLinkPeerCapabilities(false, LunaLinkFrame.MaxPayloadSize));
        await conn.SendAsync(conn.BuildFrame(LunaLinkMessageType.HelloAck, ackPayload), ct);

        // From here on the node may use the negotiated container and skip the CRC.
        conn.ReceiveLz4Block = negotiated.Lz4Block;
        conn.ReceiveNoCrc = negotiated.NoCrc;
    }

    /// <summary>
    /// Spec section 11.2. A GUID pattern authorizes exactly that TagId. A name pattern authorizes the name only:
    /// the TagId sent with it is bound to the first node that publishes it under an owned name, and a TagId
    /// already bound to another node is refused, so a node cannot pair another node's TagId with its own name.
    /// </summary>
    private async Task<bool> OwnsTagAsync(string nodeId, LunaLinkNodeEntry entry, Guid tagId, string? tagName, CancellationToken ct)
    {
        if (entry.OwnedTags.Count == 0) return true;
        if (entry.OwnedTags.Any(p => Guid.TryParse(p, out var g) && g == tagId))
        {
            _nodeTracker.RecordTagOwner(tagId, nodeId);
            return true;
        }
        if (tagName == null || !LunaLinkNodeRegistry.Covers(entry.OwnedTags.Where(p => !Guid.TryParse(p, out _)).ToList(), tagId, tagName, whenEmpty: false))
            return false;

        var known = _nodeTracker.GetTagOwner(tagId);
        if (known != null) return known == nodeId;
        if (_registry != null && await _registry.FindExplicitOwnerAsync(tagId, ct) is { } explicitOwner)
        {
            _nodeTracker.RecordTagOwner(tagId, explicitOwner);
            return explicitOwner == nodeId;
        }
        var owner = _inbox is ILunaLinkTagOwnerStore store ? await store.ClaimTagAsync(tagId, nodeId, ct) : nodeId;
        _nodeTracker.RecordTagOwner(tagId, owner);
        return owner == nodeId;
    }

    private async Task<(string? Code, string? Text, LunaLinkNodeEntry? Entry)> AuthenticateAsync(
        LunaLinkConnection conn, HelloMessage hello, CancellationToken ct)
    {
        switch (_options.AuthMode)
        {
            case LunaLinkAuthMode.Shared:
                if (!string.IsNullOrEmpty(_options.AuthToken) && !TokenMatches(hello.AuthToken, _options.AuthToken))
                    return ("invalid-credentials", "Invalid authentication token.", null);
                return (null, null, null);

            case LunaLinkAuthMode.PerNode:
            {
                var entry = await _registry!.FindAsync(hello.NodeId, ct);
                if (entry == null) return ("unknown-node", "Node is not registered.", null);
                if (!entry.Enabled) return ("node-disabled", "Node is disabled.", null);
                if (!LunaLinkNodeRegistry.TokenMatches(entry, hello.AuthToken))
                    return ("invalid-credentials", "Invalid authentication token.", null);
                // A pinned certificate is required, not optional: a token alone must not bypass the pin.
                if (entry.CertificateThumbprint != null &&
                    (conn.RemoteCertificate == null ||
                     !LunaLinkNodeRegistry.ThumbprintMatches(conn.RemoteCertificate, entry.CertificateThumbprint)))
                    return ("certificate-mismatch", "This node must present its registered client certificate.", null);
                return (null, null, entry);
            }

            case LunaLinkAuthMode.Certificate:
            {
                var cert = conn.RemoteCertificate;
                if (cert == null) return ("certificate-mismatch", "A client certificate is required.", null);
                if (!LunaLinkNodeRegistry.CertificateNamesNode(cert, hello.NodeId))
                    return ("certificate-mismatch", "Client certificate is not issued to this NodeId.", null);
                LunaLinkNodeEntry? entry = null;
                if (_registry != null)
                {
                    entry = await _registry.FindAsync(hello.NodeId, ct);
                    if (entry == null) return ("unknown-node", "Node is not registered.", null);
                    if (!entry.Enabled) return ("node-disabled", "Node is disabled.", null);
                    if (entry.CertificateThumbprint != null &&
                        !LunaLinkNodeRegistry.ThumbprintMatches(cert, entry.CertificateThumbprint))
                        return ("certificate-mismatch", "Client certificate does not match the registered thumbprint.", null);
                }
                return (null, null, entry);
            }

            default:
                return ("invalid-credentials", "Unsupported authentication mode.", null);
        }
    }

    private async Task RejectAsync(LunaLinkConnection conn, string code, string? text, HelloMessage? hello, CancellationToken ct)
    {
        var reason = string.IsNullOrEmpty(text) ? code : $"{code}: {text}";
        _logger.LogWarning("LunaLink: Hello from node '{NodeId}' at {Remote} rejected: {Reason}",
            LogText(hello?.NodeId ?? "?"), conn.RemoteEndpoint, reason);
        // Do not tell an unauthenticated peer whether a NodeId exists or is disabled (spec 11.1).
        if (!_options.DetailedRejectReasons && code is "unknown-node" or "node-disabled" or "invalid-credentials")
            reason = "invalid-credentials: Invalid credentials.";
        LunaLinkTelemetry.HelloRejected.Add(1, new KeyValuePair<string, object?>("reason", code));
        // Never compress the rejection: the node may not be able to decompress it.
        conn.PeerCapabilities = new LunaLinkPeerCapabilities(false, LunaLinkCapabilities.MinMaxPayloadBytes);
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HelloAck, new HelloAckMessage
        {
            Accepted = false,
            RejectReason = Truncate(reason, 200),
            SupportedVersions = LunaLinkFrame.SupportedVersions
        }), ct);
        // Deliver the rejection, then drop the peer so it cannot keep the socket open.
        await conn.CloseAsync(TimeSpan.FromSeconds(2));
    }

    /// <summary>
    /// Makes node-supplied text safe to log: control characters (including line breaks, which could forge log lines)
    /// become <c>?</c>, and the text is cut to 128 characters.
    /// </summary>
    internal static string LogText(string? text)
    {
        if (string.IsNullOrEmpty(text)) return "";
        var span = text.Length > 128 ? text.AsSpan(0, 128) : text.AsSpan();
        var chars = new char[span.Length];
        for (var i = 0; i < span.Length; i++)
            chars[i] = char.IsControl(span[i]) || span[i] is '\u2028' or '\u2029' ? '?' : span[i];
        return text.Length > 128 ? new string(chars) + "..." : new string(chars);
    }

    private static string? Truncate(string? text, int maxLength) =>
        text == null || text.Length <= maxLength ? text : text[..maxLength];

    private async Task HandleTagDelta(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var msg = conn.Decode<TagDeltaMessage>(frame);
        using var activity = LunaLinkTelemetry.ActivitySource.StartActivity("lunalink.batch", ActivityKind.Server);
        activity?.SetTag("lunalink.node_id", conn.NodeId);
        activity?.SetTag("lunalink.node_sequence", msg.NodeSequence);

        if (string.IsNullOrWhiteSpace(conn.NodeId) || msg.NodeSequence <= 0)
        {
            await SendDeltaAckAsync(conn, msg.NodeSequence, false, 1, false, "Node identity or sequence is invalid.", ct);
            return;
        }
        var nodeId = conn.NodeId;
        var node = _nodeTracker.GetNode(nodeId);

        // Spec section 11.2: values for tags the node does not own.
        var deltas = msg.Deltas;
        if (node?.Entry is { OwnedTags.Count: > 0 } entry && _options.UnauthorizedTagMode != LunaLinkUnauthorizedTagMode.Off)
        {
            var unauthorized = new List<TagDeltaItem>();
            foreach (var d in deltas)
                if (!await OwnsTagAsync(nodeId, entry, LunaLinkSerializer.BytesToGuid(d.TagId), d.TagName, ct))
                    unauthorized.Add(d);
            // Events may name a source tag; it must be one of the node's own tags too.
            var badEvents = new List<EventItem>();
            foreach (var ev in msg.Events ?? [])
                if (ev.SourceTagId is { Length: 16 } src && !await OwnsTagAsync(nodeId, entry, new Guid(src), null, ct))
                    badEvents.Add(ev);
            if (badEvents.Count > 0)
            {
                foreach (var ev in badEvents)
                {
                    var tagId = new Guid(ev.SourceTagId!);
                    _logger.LogWarning("LunaLink: Node '{NodeId}' raised an event for tag {TagId} it does not own.", nodeId, tagId);
                    try { await _callback.OnUnauthorizedTagAsync(nodeId, tagId, null, ct); }
                    catch (Exception ex) { _logger.LogError(ex, "LunaLink: OnUnauthorizedTagAsync failed."); }
                }
                if (_options.UnauthorizedTagMode != LunaLinkUnauthorizedTagMode.Reject)
                    msg.Events = msg.Events!.Where(e => !badEvents.Contains(e)).ToArray();
            }
            if (unauthorized.Count > 0 || (badEvents.Count > 0 && _options.UnauthorizedTagMode == LunaLinkUnauthorizedTagMode.Reject))
            {
                foreach (var d in unauthorized)
                {
                    var tagId = LunaLinkSerializer.BytesToGuid(d.TagId);
                    _logger.LogWarning("LunaLink: Node '{NodeId}' published tag {TagId} ({TagName}) it does not own.", nodeId, tagId, LogText(d.TagName));
                    try { await _callback.OnUnauthorizedTagAsync(nodeId, tagId, d.TagName, ct); }
                    catch (Exception ex) { _logger.LogError(ex, "LunaLink: OnUnauthorizedTagAsync failed."); }
                }
                if (_options.UnauthorizedTagMode == LunaLinkUnauthorizedTagMode.Reject)
                {
                    await SendDeltaAckAsync(conn, msg.NodeSequence, false, msg.NodeSequence, false, "unauthorized-tag", ct);
                    await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.UnauthorizedTag,
                        $"Batch {msg.NodeSequence} contains {unauthorized.Count + badEvents.Count} tags this node does not own.");
                    return;
                }
                var drop = unauthorized.ToHashSet();
                deltas = deltas.Where(d => !drop.Contains(d)).ToArray();
            }
        }

        var check = await LunaLinkInboxRules.CheckAsync(_inbox, nodeId, msg.NodeSequence, ct);
        if (check.Decision == InboxDecision.Duplicate)
        {
            LunaLinkTelemetry.Duplicates.Add(1);
            await SendDeltaAckAsync(conn, msg.NodeSequence, true, check.ExpectedSequence, true, null, ct);
            return;
        }
        if (check.Decision == InboxDecision.Gap)
        {
            _logger.LogError("LunaLink sequence gap for node {NodeId}: expected {Expected}, received {Received}",
                nodeId, check.ExpectedSequence, msg.NodeSequence);
            LunaLinkTelemetry.Gaps.Add(1);
            _nodeTracker.RecordSequenceGap(nodeId, check.ExpectedSequence, msg.NodeSequence);
            await _callback.OnSequenceGapAsync(nodeId, check.ExpectedSequence, msg.NodeSequence, ct);

            if (msg.IsResyncBaseline)
            {
                _logger.LogWarning(
                    "LunaLink accepting full-state resync baseline for node {NodeId} at sequence {Sequence}; unavailable historical deltas were skipped.",
                    nodeId,
                    msg.NodeSequence);
                LunaLinkTelemetry.ResyncsAccepted.Add(1);
                if (!await TryProcessAndCommitAsync(conn, node, msg, deltas, ct)) return;
                _nodeTracker.ResolveSequenceGap(nodeId);
                await SendDeltaAckAsync(conn, msg.NodeSequence, true, msg.NodeSequence + 1, false, null, ct);
                return;
            }

            await SendDeltaAckAsync(conn, msg.NodeSequence, false, check.ExpectedSequence, false, "Sequence gap detected.", ct);
            return;
        }

        if (msg.IsResyncBaseline) LunaLinkTelemetry.ResyncsAccepted.Add(1);
        if (!await TryProcessAndCommitAsync(conn, node, msg, deltas, ct)) return;
        await SendDeltaAckAsync(conn, msg.NodeSequence, true, msg.NodeSequence + 1, false, null, ct);

        // Spec section 7.3: forward the values to other nodes that subscribed to them.
        if (_options.ForwardSubscribedValues && deltas.Length > 0)
            _ = ForwardToSubscribersAsync(nodeId, msg.BatchTimestampMs, deltas, ct);
    }

    private async Task ForwardToSubscribersAsync(string sourceNodeId, long batchTimestampMs, TagDeltaItem[] deltas, CancellationToken ct)
    {
        try
        {
            if (!_nodeTracker.GetAllNodes().Any(n => n.NodeId != sourceNodeId && n.Connection.PeerCapabilities.MasterDelta &&
                                                     n.SubscribedTags is { Count: > 0 }))
                return;
            await _nodeTracker.BroadcastTagDeltaAsync(new TagDeltaMessage { Deltas = deltas, BatchTimestampMs = batchTimestampMs },
                sourceNodeId, onlyMasterDeltaNodes: true, ct);
        }
        catch (Exception ex) { _logger.LogWarning(ex, "LunaLink: forwarding values of node {NodeId} failed.", sourceNodeId); }
    }

    // Spec section 8.2: when the application or the inbox fails, nothing was committed. The batch is
    // refused with ExpectedSequence equal to its own sequence, and the node sends it again.
    private async Task<bool> TryProcessAndCommitAsync(LunaLinkConnection conn, NodeState? node, TagDeltaMessage msg, TagDeltaItem[] deltas, CancellationToken ct)
    {
        try
        {
            await ProcessAndCommitAsync(conn, node, msg, deltas, ct);
            return true;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            _logger.LogError(ex, "LunaLink: Processing batch {Sequence} of node {NodeId} failed; the node will retry.", msg.NodeSequence, conn.NodeId);
            await SendDeltaAckAsync(conn, msg.NodeSequence, false, msg.NodeSequence, false, "processing-failed", ct);
            return false;
        }
    }

    private async Task ProcessAndCommitAsync(LunaLinkConnection conn, NodeState? node, TagDeltaMessage msg, TagDeltaItem[] deltas, CancellationToken ct)
    {
        var nodeId = conn.NodeId!;
        var uncertain = _options.MarkClockSkewedValuesUncertain && node?.ClockSkew != null;
        var points = deltas.Select(delta => new LunaLinkDataPoint(
            LunaLinkSerializer.BytesToGuid(delta.TagId),
            delta.TagName,
            LunaLinkValueEncoder.Decode(delta.ValueBytes, (LunaLinkDataType)delta.DataType),
            uncertain && (LunaLinkQuality)delta.Quality == LunaLinkQuality.Good ? LunaLinkQuality.Uncertain : (LunaLinkQuality)delta.Quality,
            DateTimeOffset.FromUnixTimeMilliseconds(delta.TimestampMs),
            (LunaLinkDataType)delta.DataType)).ToList();
        var events = (msg.Events ?? []).Select(LunaLinkEvent.FromWire).ToList();

        if (_inbox is ILunaLinkTransactionalInbox transactional)
        {
            await transactional.ProcessAndCommitAsync(new LunaLinkInboundBatch(nodeId, msg.NodeSequence, points, events, msg.IsResyncBaseline), ct);
        }
        else
        {
            if (points.Count > 0)
                await _callback.ProcessBatchAsync(nodeId, msg.NodeSequence, points, ct);
            if (events.Count > 0)
            {
                // Process first, record afterwards: a crash in between repeats the event, never loses it.
                var fresh = await _inbox.FilterNewEventsAsync(events.Select(e => e.EventId).ToList(), ct);
                var newEvents = events.Where(e => fresh.Contains(e.EventId)).GroupBy(e => e.EventId).Select(g => g.First()).ToList();
                if (newEvents.Count > 0)
                {
                    await _callback.ProcessEventsAsync(nodeId, newEvents, ct);
                    await _inbox.RecordEventsAsync(newEvents.Select(e => e.EventId).ToList(), ct);
                    LunaLinkTelemetry.Events.Add(newEvents.Count);
                }
            }
            await _inbox.CommitAsync(nodeId, msg.NodeSequence, ct);
        }
        LunaLinkTelemetry.BatchesProcessed.Add(1);
        LunaLinkTelemetry.ValuesProcessed.Add(points.Count);
    }

    private async Task HandleHistoryBatch(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var msg = conn.Decode<HistoryBatchMessage>(frame);
        var ack = new HistoryBatchAckMessage { BatchId = msg.BatchId };
        try
        {
            if (string.IsNullOrWhiteSpace(conn.NodeId))
                throw new InvalidOperationException("Node is not registered.");
            var entry = _nodeTracker.GetNode(conn.NodeId)?.Entry;
            var items = msg.Samples.AsEnumerable();
            if (entry is { OwnedTags.Count: > 0 } && _options.UnauthorizedTagMode != LunaLinkUnauthorizedTagMode.Off)
            {
                var bad = new List<TagDeltaItem>();
                foreach (var s in items)
                    if (!await OwnsTagAsync(conn.NodeId, entry, LunaLinkSerializer.BytesToGuid(s.TagId), s.TagName, ct))
                        bad.Add(s);
                if (bad.Count > 0)
                {
                    foreach (var s in bad)
                        await _callback.OnUnauthorizedTagAsync(conn.NodeId, LunaLinkSerializer.BytesToGuid(s.TagId), s.TagName, ct);
                    if (_options.UnauthorizedTagMode == LunaLinkUnauthorizedTagMode.Reject)
                        throw new UnauthorizedAccessException("unauthorized-tag");
                    var drop = bad.ToHashSet();
                    items = items.Where(s => !drop.Contains(s));
                }
            }
            var samples = items.Select(sample => new LunaLinkTagSnapshot
            {
                TagId = LunaLinkSerializer.BytesToGuid(sample.TagId),
                TagName = sample.TagName,
                Value = LunaLinkValueEncoder.Decode(sample.ValueBytes, (LunaLinkDataType)sample.DataType),
                Quality = (LunaLinkQuality)sample.Quality,
                Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(sample.TimestampMs),
                DataType = (LunaLinkDataType)sample.DataType
            }).ToArray();
            await _callback.ProcessHistoryBatchAsync(conn.NodeId, samples, ct);
            ack.Accepted = true;
        }
        catch (Exception ex)
        {
            // The application's exception text stays in the master log; the node only learns that processing failed.
            ack.Error = "processing-failed";
            _logger.LogError(ex, "LunaLink historian batch {BatchId} failed for node {NodeId}.", msg.BatchId, conn.NodeId);
        }
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HistoryBatchAck, ack), ct);
    }

    private static async Task SendDeltaAckAsync(LunaLinkConnection conn, long sequence, bool accepted,
        long expected, bool duplicate, string? error, CancellationToken ct)
    {
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.TagDeltaAck, new TagDeltaAckMessage
        {
            NodeSequence = sequence,
            Accepted = accepted,
            ExpectedSequence = expected,
            Duplicate = duplicate,
            Error = error
        }), ct);
    }

    private async Task HandleHeartbeat(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var hb = conn.Decode<HeartbeatMessage>(frame);
        var nodeId = conn.NodeId ?? "";

        // Registry changes reach live sessions at the next heartbeat: a removed or disabled node is closed,
        // and new permissions apply from now on.
        if (_registry != null && _options.AuthMode != LunaLinkAuthMode.Shared)
        {
            var current = await _registry.FindAsync(nodeId, ct);
            if (current is not { Enabled: true } ||
                (_nodeTracker.GetNode(nodeId)?.Entry is { } previous && !previous.TokenHashes.Any(current.TokenHashes.Contains) &&
                 _options.AuthMode == LunaLinkAuthMode.PerNode))
            {
                _logger.LogWarning("LunaLink: Node '{NodeId}' was disabled, removed or had its tokens replaced; closing its session.", nodeId);
                await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.NotAuthenticated, "Node credentials were revoked.");
                return;
            }
            _nodeTracker.SetEntry(nodeId, conn, current);
        }
        _nodeTracker.UpdateHeartbeat(nodeId, hb);
        await CheckClockSkewAsync(nodeId, hb, ct);
        await _callback.OnNodeHeartbeatAsync(nodeId, hb, ct);

        if (_options.EnableFailoverLeases &&
            !await _inbox.TryAcquireLeaseAsync(nodeId, _masterId, TimeSpan.FromSeconds(Math.Max(1, _options.LeaseSeconds)), ct))
        {
            // Another master took over (for example after a network split); this one must stop serving the node.
            _logger.LogWarning("LunaLink: Lease for node '{NodeId}' is held by another master; closing this session.", nodeId);
            await conn.SendErrorAndCloseAsync(LunaLinkErrorCode.ShuttingDown, "leased-by-other-master");
            return;
        }

        // Notify callback about heartbeat update in database
        try
        {
            await _callback.OnNodeHelloAsync(nodeId, "", conn.RemoteEndpoint, ct);
        }
        catch { }

        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HeartbeatAck, new HeartbeatAckMessage
        {
            ServerTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        }), ct);
    }

    private async Task CheckClockSkewAsync(string nodeId, HeartbeatMessage hb, CancellationToken ct)
    {
        if (_options.ClockSkewThresholdSeconds <= 0 || hb.TimestampMs <= 0) return;
        var skew = DateTimeOffset.FromUnixTimeMilliseconds(hb.TimestampMs) - DateTimeOffset.UtcNow;
        var previous = _nodeTracker.GetNode(nodeId)?.ClockSkew;
        if (skew.Duration() > TimeSpan.FromSeconds(_options.ClockSkewThresholdSeconds))
        {
            _nodeTracker.SetClockSkew(nodeId, skew);
            _logger.LogWarning("LunaLink: Clock of node '{NodeId}' is off by {Seconds:F1}s.", nodeId, skew.TotalSeconds);
            try { await _callback.OnClockSkewAsync(nodeId, skew, ct); }
            catch (Exception ex) { _logger.LogError(ex, "LunaLink: OnClockSkewAsync failed."); }
        }
        else if (previous != null)
        {
            _nodeTracker.SetClockSkew(nodeId, null);
            _logger.LogInformation("LunaLink: Clock of node '{NodeId}' is back within the threshold.", nodeId);
        }
    }

    private async Task HandleSnapshotReq(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var req = conn.Decode<SnapshotReqMessage>(frame);

        // Build snapshot from TagEngine cache via Callback
        var tagIds = req.TagIds?.Select(LunaLinkSerializer.BytesToGuid);
        var snapshot = await _callback.GetSnapshotAsync(tagIds, ct);

        var deltas = snapshot.Select(entry => new TagDeltaItem
        {
            TagId = LunaLinkSerializer.GuidToBytes(entry.TagId),
            ValueBytes = LunaLinkValueEncoder.Encode(entry.Value, entry.DataType),
            Quality = (byte)entry.Quality,
            TimestampMs = entry.Timestamp.ToUnixTimeMilliseconds(),
            DataType = (byte)entry.DataType
        }).ToArray();

        // Split into as many responses as the node's payload limit requires. Each response is
        // self-contained, so a node simply applies them in turn.
        var chunks = LunaLinkChunker.Chunk(deltas, conn.PeerCapabilities.MaxPayloadBytes, out var skipped);
        if (skipped > 0)
            _logger.LogWarning(
                "LunaLink: {Count} snapshot values for node '{NodeId}' exceed its payload limit of {Max} bytes and were not sent.",
                skipped, conn.NodeId, conn.PeerCapabilities.MaxPayloadBytes);
        if (chunks.Count == 0) chunks.Add([]); // always answer, even with an empty snapshot

        var serverTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (var chunk in chunks)
        {
            await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.SnapshotResp, new SnapshotRespMessage
            {
                Tags = chunk,
                ServerTimeMs = serverTimeMs
            }), ct);
        }
    }

    private async Task HandlePing(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var ping = conn.Decode<PingMessage>(frame);
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.Pong, new PongMessage
        {
            EchoTimestampMs = ping.TimestampMs,
            ServerTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        }), ct);
    }

    private void OnConnectionClosed(LunaLinkConnection conn)
    {
        _guard.Release(conn);
        if (conn.NodeId == null) return;
        var nodeId = conn.NodeId;
        if (_stopping) conn.SetCloseReason(LunaLinkDisconnectReason.ServerStopping);
        var reason = conn.CloseReason ?? LunaLinkDisconnectReason.ConnectionLost;
        var current = _nodeTracker.RemoveConnection(nodeId, conn);
        if (current)
            _logger.LogWarning("LunaLink: Node '{NodeId}' disconnected ({Reason}).", nodeId, reason);
        else
            _logger.LogInformation("LunaLink: Superseded connection for node '{NodeId}' from {Remote} closed.", nodeId, conn.RemoteEndpoint);
        LunaLinkTelemetry.Disconnects.Add(1, new KeyValuePair<string, object?>("reason", reason.ToString()));

        _ = Task.Run(async () =>
        {
            try { await _callback.OnNodeDisconnectedAsync(nodeId, reason, CancellationToken.None); }
            catch (Exception ex) { _logger.LogError(ex, "LunaLink: OnNodeDisconnectedAsync failed for {NodeId}.", nodeId); }
            if (current && _options.EnableFailoverLeases)
            {
                try { await _inbox.ReleaseLeaseAsync(nodeId, _masterId, CancellationToken.None); }
                catch (Exception ex) { _logger.LogDebug(ex, "LunaLink: releasing lease for {NodeId} failed.", nodeId); }
            }
        });
    }

    // Constant-time comparison so response timing does not leak how much of the token matched.
    // Hashing first gives fixed-length inputs, so the token length is not leaked either.
    private static bool TokenMatches(string? presented, string expected) =>
        presented != null &&
        System.Security.Cryptography.CryptographicOperations.FixedTimeEquals(
            System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(presented)),
            System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(expected)));

    private bool ValidateClientCertificate(object sender, X509Certificate? cert, X509Chain? chain, SslPolicyErrors errors)
    {
        var required = _options.ClientCertificateRequired || _options.AuthMode == LunaLinkAuthMode.Certificate;
        if (cert == null) return !required;

        var ca = _options.ClientCertificateAuthority;
        if (ca != null)
        {
            // Validate against the configured CA only.
            using var custom = new X509Chain();
            custom.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            custom.ChainPolicy.CustomTrustStore.Add(ca);
            custom.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            // Only certificates issued for client authentication identify a node.
            custom.ChainPolicy.ApplicationPolicy.Add(new System.Security.Cryptography.Oid("1.3.6.1.5.5.7.3.2"));
            var leaf = cert as X509Certificate2 ?? X509CertificateLoader.LoadCertificate(cert.GetRawCertData());
            return custom.Build(leaf);
        }
        if (!required) return true;
        return errors == SslPolicyErrors.None;
    }
}
