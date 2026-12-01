using System;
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
    private readonly LunaLinkInbox _inbox;
    private TcpListener? _listener;

    public LunaLinkServer(
        ILogger<LunaLinkServer> logger,
        IOptions<LunaLinkOptions> options,
        LunaLinkNodeTracker nodeTracker,
        ILunaLinkServerCallback callback)
    {
        _logger = logger;
        _options = options.Value;
        _nodeTracker = nodeTracker;
        _callback = callback;
        _inbox = new LunaLinkInbox(logger);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _inbox.InitializeAsync(stoppingToken);
        _listener = new TcpListener(IPAddress.Any, _options.Port);
        _listener.Start();
        _logger.LogInformation("LunaLink Server listening on port {Port}", _options.Port);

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
            _listener.Stop();
            _logger.LogInformation("LunaLink Server stopped.");
        }
    }

    /// <summary>Number of client connections currently being served.</summary>
    internal int ActiveConnectionCount => Volatile.Read(ref _activeConnections);
    private int _activeConnections;

    private async Task HandleClientAsync(TcpClient tcpClient, CancellationToken ct)
    {
        Interlocked.Increment(ref _activeConnections);
        var remote = tcpClient.Client.RemoteEndPoint?.ToString() ?? "unknown";
        _logger.LogInformation("LunaLink: Incoming connection from {Remote}", remote);

        LunaLinkConnection? conn = null;
        var handshakeTimeout = TimeSpan.FromSeconds(Math.Max(1, _options.HandshakeTimeoutSeconds));
        try
        {
            Stream stream = tcpClient.GetStream();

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
                        ClientCertificateRequired = _options.ClientCertificateRequired,
                        EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13
                    }, tlsTimeout.Token);
                stream = sslStream;
            }

            conn = new LunaLinkConnection(stream, remote, _logger);
            var connection = conn;
            connection.FrameReceived += frame => OnFrameReceived(connection, frame, ct);
            connection.Disconnected += () => OnNodeDisconnected(connection);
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
            if (conn != null) await conn.DisposeAsync();
            tcpClient.Dispose();
            Interlocked.Decrement(ref _activeConnections);
        }
    }

    private async Task OnFrameReceived(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        try
        {
            // Until a node has completed Hello (and passed the token check) it may only
            // introduce itself or ping. Everything else would expose master data or state
            // to an unauthenticated peer.
            if (conn.NodeId == null &&
                frame.MessageType is not (LunaLinkMessageType.Hello or LunaLinkMessageType.Ping))
            {
                _logger.LogWarning("LunaLink [{Remote}]: Ignoring {Type} received before Hello.",
                    conn.RemoteEndpoint, frame.MessageType);
                return;
            }

            switch (frame.MessageType)
            {
                case LunaLinkMessageType.Hello:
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
                    await HandleSubscribe(conn, frame);
                    break;

                case LunaLinkMessageType.TagWriteAck:
                    var writeAck = LunaLinkSerializer.Deserialize<TagWriteAckMessage>(frame.Payload, frame.Flags);
                    _logger.LogDebug("LunaLink: Write ack seq={Seq} success={Ok} error={Err}",
                        writeAck.SeqRef, writeAck.Success, writeAck.ErrorMessage);
                    _nodeTracker.ResolveWriteAck(writeAck);
                    break;

                case LunaLinkMessageType.Ping:
                    await HandlePing(conn, frame, ct);
                    break;

                default:
                    _logger.LogWarning("LunaLink [{Remote}]: Unknown message type {Type}", conn.RemoteEndpoint, frame.MessageType);
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "LunaLink [{Remote}]: Error processing {Type}", conn.RemoteEndpoint, frame.MessageType);
        }
    }

    private async Task HandleSubscribe(LunaLinkConnection conn, LunaLinkFrame frame)
    {
        if (conn.NodeId == null) return;
        var sub = LunaLinkSerializer.Deserialize<SubscribeMessage>(frame.Payload, frame.Flags);
        var tagGuids = sub.TagIds.Select(LunaLinkSerializer.BytesToGuid);
        _nodeTracker.RegisterSubscriptions(conn.NodeId, tagGuids);
        await Task.CompletedTask;
    }

    private async Task HandleHello(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var hello = LunaLinkSerializer.Deserialize<HelloMessage>(frame.Payload, frame.Flags);
        _logger.LogInformation("LunaLink: Node '{Name}' ({NodeId}) connected", hello.NodeName, hello.NodeId);

        string? rejectReason = null;
        LunaLinkPeerCapabilities negotiated = LunaLinkPeerCapabilities.Default;
        string[] acceptedCapabilities = [];
        if (!string.IsNullOrEmpty(_options.AuthToken) && !TokenMatches(hello.AuthToken, _options.AuthToken))
            rejectReason = "Invalid authentication token.";
        else if (string.IsNullOrWhiteSpace(hello.NodeId))
            rejectReason = "Node identity is required.";
        else if (!LunaLinkCapabilities.TryNegotiate(hello.Capabilities, out negotiated, out acceptedCapabilities, out var capabilityError))
            rejectReason = capabilityError;

        if (rejectReason != null)
        {
            _logger.LogWarning("LunaLink: Connection from node '{Name}' at {Remote} rejected: {Reason}",
                hello.NodeName, conn.RemoteEndpoint, rejectReason);
            // Never compress the rejection: the node may not be able to decompress it.
            conn.PeerCapabilities = new LunaLinkPeerCapabilities(false, LunaLinkCapabilities.MinMaxPayloadBytes);
            await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HelloAck, new HelloAckMessage
            {
                Accepted = false,
                RejectReason = Truncate(rejectReason, 200)
            }), ct);
            // Deliver the rejection, then drop the peer so it cannot keep the socket open.
            await conn.CloseAsync(TimeSpan.FromSeconds(2));
            return;
        }

        // Apply the node's limits before it is registered, so nothing (e.g. a broadcast) can
        // reach it in a form it cannot read.
        conn.PeerCapabilities = negotiated;
        conn.NodeId = hello.NodeId;
        _nodeTracker.RegisterConnection(hello.NodeId, hello.NodeName, conn);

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

        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HelloAck, new HelloAckMessage
        {
            AssignedNodeId = hello.NodeId,
            ServerTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            HeartbeatIntervalSeconds = 5,
            Accepted = true,
            Capabilities = acceptedCapabilities
        }), ct);
    }

    private static string? Truncate(string? text, int maxLength) =>
        text == null || text.Length <= maxLength ? text : text[..maxLength];

    private async Task HandleTagDelta(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var msg = LunaLinkSerializer.Deserialize<TagDeltaMessage>(frame.Payload, frame.Flags);

        if (string.IsNullOrWhiteSpace(conn.NodeId) || msg.NodeSequence <= 0)
        {
            await SendDeltaAckAsync(conn, msg.NodeSequence, false, 1, false, "Node identity or sequence is invalid.", ct);
            return;
        }

        var check = await _inbox.CheckAsync(conn.NodeId, msg.NodeSequence, ct);
        if (check.Decision == InboxDecision.Duplicate)
        {
            await SendDeltaAckAsync(conn, msg.NodeSequence, true, check.ExpectedSequence, true, null, ct);
            return;
        }
        if (check.Decision == InboxDecision.Gap)
        {
            _logger.LogError("LunaLink sequence gap for node {NodeId}: expected {Expected}, received {Received}",
                conn.NodeId, check.ExpectedSequence, msg.NodeSequence);
            _nodeTracker.RecordSequenceGap(conn.NodeId, check.ExpectedSequence, msg.NodeSequence);
            await _callback.OnSequenceGapAsync(conn.NodeId, check.ExpectedSequence, msg.NodeSequence, ct);

            if (msg.IsResyncBaseline)
            {
                _logger.LogWarning(
                    "LunaLink accepting full-state resync baseline for node {NodeId} at sequence {Sequence}; unavailable historical deltas were skipped.",
                    conn.NodeId,
                    msg.NodeSequence);
                await ProcessDeltasAsync(msg.Deltas, ct);
                await _inbox.CommitAsync(conn.NodeId, msg.NodeSequence, ct);
                _nodeTracker.ResolveSequenceGap(conn.NodeId);
                await SendDeltaAckAsync(conn, msg.NodeSequence, true, msg.NodeSequence + 1, false, null, ct);
                return;
            }

            await SendDeltaAckAsync(conn, msg.NodeSequence, false, check.ExpectedSequence, false, "Sequence gap detected.", ct);
            return;
        }

        await ProcessDeltasAsync(msg.Deltas, ct);
        await _inbox.CommitAsync(conn.NodeId, msg.NodeSequence, ct);
        await SendDeltaAckAsync(conn, msg.NodeSequence, true, msg.NodeSequence + 1, false, null, ct);
    }

    private async Task ProcessDeltasAsync(IEnumerable<TagDeltaItem> deltas, CancellationToken ct)
    {
        foreach (var delta in deltas)
        {
            var tagId = LunaLinkSerializer.BytesToGuid(delta.TagId);
            var quality = (LunaLinkQuality)delta.Quality;
            var timestamp = DateTimeOffset.FromUnixTimeMilliseconds(delta.TimestampMs);
            var value = LunaLinkValueEncoder.Decode(delta.ValueBytes, (LunaLinkDataType)delta.DataType);

            await _callback.ProcessDataPointAsync(tagId, delta.TagName, value, quality, timestamp, (LunaLinkDataType)delta.DataType);
        }
    }

    private async Task HandleHistoryBatch(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var msg = LunaLinkSerializer.Deserialize<HistoryBatchMessage>(frame.Payload, frame.Flags);
        var ack = new HistoryBatchAckMessage { BatchId = msg.BatchId };
        try
        {
            if (string.IsNullOrWhiteSpace(conn.NodeId))
                throw new InvalidOperationException("Node is not registered.");
            var samples = msg.Samples.Select(sample => new LunaLinkTagSnapshot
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
            // Bounded so the ack always fits a node's negotiated payload limit.
            ack.Error = Truncate(ex.Message, 200);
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
        var hb = LunaLinkSerializer.Deserialize<HeartbeatMessage>(frame.Payload, frame.Flags);
        _nodeTracker.UpdateHeartbeat(conn.NodeId ?? "", hb);
        await _callback.OnNodeHeartbeatAsync(conn.NodeId ?? "", hb, ct);

        // Notify callback about heartbeat update in database
        try
        {
            await _callback.OnNodeHelloAsync(conn.NodeId ?? "", "", conn.RemoteEndpoint, ct);
        }
        catch { }

        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.HeartbeatAck, new HeartbeatAckMessage
        {
            ServerTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        }), ct);
    }

    private async Task HandleSnapshotReq(LunaLinkConnection conn, LunaLinkFrame frame, CancellationToken ct)
    {
        var req = LunaLinkSerializer.Deserialize<SnapshotReqMessage>(frame.Payload, frame.Flags);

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
        var ping = LunaLinkSerializer.Deserialize<PingMessage>(frame.Payload, frame.Flags);
        await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.Pong, new PongMessage
        {
            EchoTimestampMs = ping.TimestampMs,
            ServerTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        }), ct);
    }

    private void OnNodeDisconnected(LunaLinkConnection conn)
    {
        if (conn.NodeId != null)
        {
            if (_nodeTracker.RemoveConnection(conn.NodeId, conn))
                _logger.LogWarning("LunaLink: Node '{NodeId}' disconnected.", conn.NodeId);
            else
                _logger.LogInformation("LunaLink: Superseded connection for node '{NodeId}' from {Remote} closed.", conn.NodeId, conn.RemoteEndpoint);
        }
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
        if (!_options.ClientCertificateRequired) return true;
        return errors == SslPolicyErrors.None && cert != null;
    }
}
