using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Net.Sockets;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;
using System.Linq;
using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LunaLink;

/// <summary>
/// LunaLink Node Client: connects to a Master and streams tag deltas.
/// Runs as a BackgroundService on edge nodes.
/// Handles reconnection, failover, heartbeat, and offline outbox replay.
/// </summary>
public sealed class LunaLinkClient : BackgroundService, ILunaLinkClient
{
    private readonly ILogger<LunaLinkClient> _logger;
    private readonly LunaLinkOptions _options;
    private readonly ILunaLinkClientCallback _callback;
    private readonly LunaLinkOutbox _outbox;
    private LunaLinkConnection? _connection;
    private volatile bool _registered;
    private readonly SemaphoreSlim _replayLock = new(1, 1);
    private readonly SemaphoreSlim _reconfigureLock = new(1, 1);
    private readonly ConcurrentDictionary<long, TaskCompletionSource<TagDeltaAckMessage>> _pendingDeltaAcks = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource<HistoryBatchAckMessage>> _pendingHistoryAcks = new();
    private readonly SemaphoreSlim _historySyncLock = new(1, 1);

    private DateTime _lastCpuTime = DateTime.MinValue;
    private TimeSpan _lastProcessorTime;
    private DateTimeOffset? _lastSuccessfulSync;
    private DateTimeOffset? _connectedAt;
    private long _reconnectCount;
    private bool _hasConnected;
    private long _historySyncedSamples;
    private long _historyRemainingSamples;
    private long _historyTotalSamples;
    private volatile bool _historySyncActive;
    private string? _historySyncError;
    private int _endpointIndex;
    private volatile bool _advanceEndpoint;
    private int _heartbeatIntervalSeconds = 5;
    private LunaLinkPeerCapabilities _granted = new(true, LunaLinkFrame.MaxPayloadSize);

    public bool IsConnected => _connection?.IsAlive ?? false;

    /// <summary>True once the master accepted the session.</summary>
    public bool IsRegistered => _registered && IsConnected;

    /// <summary>Features the current master granted in HelloAck.</summary>
    public LunaLinkPeerCapabilities GrantedCapabilities => _granted;

    /// <summary>Endpoint of the master this node is connected to or trying, as <c>host:port</c>.</summary>
    public string? CurrentMasterEndpoint { get; private set; }

    /// <summary>Outbox statistics as of the last heartbeat (used by metrics and health checks).</summary>
    public LunaLinkOutboxStats LastOutboxStats { get; private set; } = new(0, 0, 0, 0);

    /// <summary>Historian samples still to be sent.</summary>
    public long HistoryRemainingSamples => Interlocked.Read(ref _historyRemainingSamples);

    /// <summary>Test-only fault injection, applied to every connection and the outbox.</summary>
    internal ILunaLinkFaultInjector? FaultInjector
    {
        get => _faultInjector;
        set { _faultInjector = value; _outbox.FaultInjector = value; }
    }
    private ILunaLinkFaultInjector? _faultInjector;

    public LunaLinkClient(
        ILogger<LunaLinkClient> logger,
        IOptions<LunaLinkOptions> options,
        ILunaLinkClientCallback callback,
        LunaLinkOutbox outbox)
    {
        _logger = logger;
        _options = options.Value;
        _callback = callback;
        _outbox = outbox;
        LunaLinkTelemetry.Register(this);
    }

    /// <summary>
    /// Stops the current connection, applies new settings and reconnects without
    /// restarting the host process. This is platform-independent.
    /// </summary>
    public async Task ReconfigureAsync(
        Action<LunaLinkOptions> configure,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(configure);
        await _reconfigureLock.WaitAsync(cancellationToken);
        try
        {
            await SayGoodbyeAsync("reconfigure");
            if (_connection is not null)
            {
                await _connection.DisposeAsync();
                _connection = null;
            }

            await base.StopAsync(cancellationToken);
            _registered = false;
            foreach (var pending in _pendingDeltaAcks.Values)
                pending.TrySetCanceled(cancellationToken);
            _pendingDeltaAcks.Clear();

            configure(_options);
            _options.LoadCertificates();
            _endpointIndex = 0;

            await StartAsync(CancellationToken.None);
            _logger.LogInformation(
                "LunaLink Client reconfigured. Target: {Endpoints}",
                string.Join(", ", _options.ResolveMasterEndpoints().Select(e => $"{e.Host}:{e.Port}")));
        }
        finally
        {
            _reconfigureLock.Release();
        }
    }

    /// <summary>Sends <c>Goodbye</c> (spec section 7.17) when negotiated, then stops.</summary>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await SayGoodbyeAsync("service-stop");
        await base.StopAsync(cancellationToken);
    }

    private async Task SayGoodbyeAsync(string reason)
    {
        var conn = _connection;
        if (conn?.IsAlive != true || !_registered || !_granted.Goodbye) return;
        try
        {
            await conn.SendAsync(conn.BuildMessageFrame(LunaLinkMessageType.Goodbye, new GoodbyeMessage { Reason = reason }));
            await conn.CloseAsync(TimeSpan.FromSeconds(1));
            _logger.LogInformation("LunaLink Client: Said goodbye to the master ({Reason}).", reason);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "LunaLink Client: Goodbye could not be sent.");
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        InitializeNodeIdentity();
        await _outbox.InitializeAsync(stoppingToken);
        var endpoints = _options.ResolveMasterEndpoints();
        _logger.LogInformation("LunaLink Client started. Masters: {Endpoints}",
            string.Join(", ", endpoints.Select(e => $"{e.Host}:{e.Port}")));

        while (!stoppingToken.IsCancellationRequested)
        {
            endpoints = _options.ResolveMasterEndpoints();
            var (host, port) = endpoints[_endpointIndex % endpoints.Length];
            CurrentMasterEndpoint = $"{host}:{port}";
            _advanceEndpoint = false;
            try
            {
                _logger.LogInformation("LunaLink: Attempting to connect to Master at {Host}:{Port}...", host, port);
                await ConnectAndRunAsync(host, port, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                var msg = ex is SocketException ? "Master not reachable" : ex.Message;
                _logger.LogWarning("LunaLink: Connection to {Host}:{Port} failed ({Message}).", host, port, msg);
                _registered = false;
                _advanceEndpoint = true;
            }

            if (stoppingToken.IsCancellationRequested) break;
            // Spec section 8.8: on failure or "leased-by-other-master", try the next master.
            if (_advanceEndpoint && endpoints.Length > 1)
            {
                _endpointIndex = (_endpointIndex + 1) % endpoints.Length;
                var next = endpoints[_endpointIndex];
                _logger.LogWarning("LunaLink: Failing over to master {Host}:{Port}.", next.Host, next.Port);
                // Trying the next master of a pair right away keeps failover short.
                if (_endpointIndex != 0) continue;
            }
            _logger.LogInformation("LunaLink: Reconnecting in {Delay}s...", _options.ReconnectDelaySeconds);
            await Task.Delay(TimeSpan.FromSeconds(_options.ReconnectDelaySeconds), stoppingToken)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private async Task ConnectAndRunAsync(string host, int port, CancellationToken ct)
    {
        // The socket and connection belong to this attempt. They are closed however it ends (stop, failed
        // handshake, dropped link), so a stopped client never leaves the master believing the node is online.
        using var tcp = new TcpClient();
        LunaLinkConnection? connection = null;
        try
        {
            connection = await ConnectAsync(tcp, host, port, ct);
            while (connection.IsAlive && !ct.IsCancellationRequested)
                await Task.Delay(200, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        finally
        {
            _registered = false;
            if (connection != null) await connection.DisposeAsync();
        }
    }

    private async Task<LunaLinkConnection> ConnectAsync(TcpClient tcp, string host, int port, CancellationToken ct)
    {
        using (var connectTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            connectTimeout.CancelAfter(TimeSpan.FromSeconds(10));
            try { await tcp.ConnectAsync(host, port, connectTimeout.Token); }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new SocketException((int)SocketError.TimedOut);
            }
        }
        if (_options.EnableTcpKeepAlive)
        {
            try
            {
                tcp.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
                tcp.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 10);
                tcp.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 5);
                tcp.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
            }
            catch (Exception ex) { _logger.LogDebug(ex, "LunaLink Client: TCP keepalive could not be enabled."); }
        }

        Stream stream = tcp.GetStream();
        if (_options.UseTls)
        {
            var ssl = new SslStream(stream, false, ValidateServerCertificate);
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = host,
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13,
                ClientCertificates = _options.ClientCertificate != null
                    ? [_options.ClientCertificate] : null
            }, ct);
            stream = ssl;
        }

        var connection = new LunaLinkConnection(stream, $"{host}:{port}", _logger)
        {
            MaxReceivePayloadBytes = Math.Clamp(_options.MaxReceivePayloadBytes,
                LunaLinkCapabilities.MinMaxPayloadBytes, LunaLinkFrame.MaxPayloadSize),
            IsTls = _options.UseTls,
            FaultInjector = _faultInjector
        };
        _connection = connection;
        _granted = new LunaLinkPeerCapabilities(true, LunaLinkFrame.MaxPayloadSize);
        _connectedAt = DateTimeOffset.UtcNow;
        if (_hasConnected)
        {
            Interlocked.Increment(ref _reconnectCount);
            LunaLinkTelemetry.Reconnects.Add(1);
        }
        _hasConnected = true;
        connection.FrameReceived += frame => OnFrameReceived(connection, frame, ct);
        connection.Disconnected += () =>
        {
            _registered = false;
            _logger.LogWarning("LunaLink Client: Disconnected from master.");
            // Batches in flight on this connection can no longer be acknowledged: fail them now
            // instead of waiting for the ACK timeout, so replay restarts on the next connection.
            foreach (var pending in _pendingDeltaAcks.Values)
                pending.TrySetException(new IOException("LunaLink Client: Connection closed before ACK was received."));
        };
        connection.Start();

        // Register with master
        await SendHelloAsync(connection, ct);

        // Start loops
        _ = Task.Run(() => HeartbeatLoop(connection, ct), ct);
        return connection;
    }

    private async Task SendHelloAsync(LunaLinkConnection connection, CancellationToken ct)
    {
        // Hello is never compressed: negotiation has not happened yet.
        var (payload, flags) = LunaLinkSerializer.Serialize(new HelloMessage
        {
            NodeId = _options.NodeId,
            NodeName = _options.NodeName,
            Version = typeof(LunaLinkClient).Assembly.GetName().Version?.ToString() ?? "1.0.0",
            Capabilities = LunaLinkCapabilities.BuildNodeCapabilities(_options),
            TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            AuthToken = _options.AuthToken
        }, new LunaLinkPeerCapabilities(false, LunaLinkFrame.MaxPayloadSize));

        await connection.SendAsync(connection.BuildFrame(LunaLinkMessageType.Hello, payload, flags), ct);
    }

    private async Task HeartbeatLoop(LunaLinkConnection connection, CancellationToken ct)
    {
        while (connection.IsAlive && !ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, _heartbeatIntervalSeconds)), ct)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (!connection.IsAlive || ct.IsCancellationRequested) break;
            if (!_registered) continue;

            try
            {
                var deviceCount = await _callback.GetConnectedDeviceCountAsync(ct);
                var inventory = await _callback.GetInventoryAsync(ct);
                var outbox = await _outbox.GetStatsAsync(ct);
                LastOutboxStats = outbox;

                await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.Heartbeat, new HeartbeatMessage
                {
                    TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    ConnectedDeviceCount = deviceCount,
                    CpuPercent = GetCpuPercent(),
                    AvailableMemoryBytes = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes,
                    PendingOutboxBatches = outbox.PendingBatches,
                    PendingOutboxTagValues = outbox.PendingTagValues,
                    PendingOutboxBytes = outbox.PendingBytes,
                    OldestOutboxAgeSeconds = outbox.OldestAgeSeconds,
                    LastSuccessfulSyncMs = _lastSuccessfulSync?.ToUnixTimeMilliseconds(),
                    ConnectedAtMs = _connectedAt?.ToUnixTimeMilliseconds() ?? 0,
                    ReconnectCount = Interlocked.Read(ref _reconnectCount),
                    Devices = inventory.Devices,
                    Tags = inventory.Tags,
                    HistorySyncMode = _options.HistorySyncMode.ToString().ToLowerInvariant(),
                    HistorySyncActive = _historySyncActive,
                    HistorySyncedSamples = Interlocked.Read(ref _historySyncedSamples),
                    HistoryRemainingSamples = Interlocked.Read(ref _historyRemainingSamples),
                    HistoryTotalSamples = Interlocked.Read(ref _historyTotalSamples),
                    HistorySyncPercent = GetHistorySyncPercent(),
                    HistorySyncError = _historySyncError
                }), ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "LunaLink Client: Heartbeat send failed.");
            }
        }
    }

    public async Task SendTagDeltaAsync(IEnumerable<(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)> deltas, CancellationToken ct = default)
    {
        var deltaItems = deltas.Select(d => new TagDeltaItem
        {
            TagId = LunaLinkSerializer.GuidToBytes(d.tagId),
            TagName = d.tagName,
            ValueBytes = LunaLinkValueEncoder.Encode(d.value, d.dataType),
            Quality = (byte)d.quality,
            TimestampMs = d.timestamp.ToUnixTimeMilliseconds(),
            DataType = (byte)d.dataType
        }).ToArray();
        if (deltaItems.Length == 0) return;

        foreach (var item in deltaItems)
        {
            if (LunaLinkValueEncoder.IsArrayType((LunaLinkDataType)item.DataType) && item.ValueBytes.Length > _options.MaxArrayValueBytes)
                throw new ArgumentException(
                    $"Value of tag {new Guid(item.TagId)} is {item.ValueBytes.Length} bytes; the limit for arrays and blobs is {_options.MaxArrayValueBytes}.");
        }

        // Persist first. The batch remains on disk until the master confirms application processing.
        await _outbox.EnqueueBatchAsync(deltaItems, ct);
        KickReplay(ct);
    }

    /// <summary>
    /// Raises an event (spec section 8.7). It is stored durably and delivered once, in order with the values,
    /// as soon as a master that supports <c>events-v1</c> accepts the session.
    /// </summary>
    public async Task SendEventAsync(LunaLinkEvent ev, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(ev);
        if (_registered && _granted.Events)
            await _outbox.EnqueueBatchAsync([], [ev.ToWire()], ct);
        else
            await _outbox.EnqueuePendingEventAsync(ev.ToWire(), ct);
        KickReplay(ct);
    }

    private void KickReplay(CancellationToken ct)
    {
        if (_connection?.IsAlive == true && _registered)
            _ = Task.Run(() => ReplayOutboxAsync(ct), CancellationToken.None);
    }

    private async Task ReplayOutboxAsync(CancellationToken ct)
    {
        if (!_registered) return;
        if (!await _replayLock.WaitAsync(0, ct)) return;

        try
        {
            _logger.LogDebug("LunaLink Client: Starting ordered outbox replay...");
            while (!ct.IsCancellationRequested && _connection?.IsAlive == true && _registered)
            {
                var connection = _connection;
                var window = Math.Max(1, _granted.Window);
                var batches = await _outbox.GetPendingSequenceBatchesAsync(window, ct);
                if (batches.Count == 0) break;
                var first = batches[0];

                try
                {
                    if (_options.HistorySyncMode != LunaLinkHistorySyncMode.Full &&
                        _options.OutboxReplayCollapseThreshold > 0 &&
                        await _outbox.GetPendingCountAsync(ct) >= _options.OutboxReplayCollapseThreshold)
                    {
                        var latestSequence = await _outbox.GetLatestPendingSequenceAsync(ct);
                        if (latestSequence is long baselineSequence &&
                            baselineSequence > first.Sequence &&
                            await TrySendResyncBaselineAsync(baselineSequence, ct))
                        {
                            var discarded = await _outbox.DeleteThroughSequenceAsync(baselineSequence, ct);
                            _logger.LogWarning(
                                "LunaLink Client: Collapsed {Count} stale outbox batches into a full-state baseline at sequence {Sequence}.",
                                discarded,
                                baselineSequence);
                            _lastSuccessfulSync = DateTimeOffset.UtcNow;
                            continue;
                        }
                    }

                    // Spec section 8.1: send up to the granted window, then collect the acks in order.
                    var inFlight = new List<(LunaLinkOutboxBatch Batch, TaskCompletionSource<TagDeltaAckMessage> Waiter, long SentAt)>();
                    try
                    {
                        foreach (var batch in batches)
                        {
                            await _outbox.MarkAttemptAsync(batch.Id, ct);
                            var waiter = new TaskCompletionSource<TagDeltaAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
                            if (!_pendingDeltaAcks.TryAdd(batch.Sequence, waiter)) return;
                            inFlight.Add((batch, waiter, Stopwatch.GetTimestamp()));
                            await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.TagDelta, ToWire(batch)), ct);
                        }

                        foreach (var (batch, waiter, sentAt) in inFlight)
                        {
                            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                            timeout.CancelAfter(TimeSpan.FromSeconds(_options.AckTimeoutSeconds));
                            var ack = await waiter.Task.WaitAsync(timeout.Token);
                            LunaLinkTelemetry.AckLatency.Record(Stopwatch.GetElapsedTime(sentAt).TotalMilliseconds);
                            if (!ack.Accepted)
                            {
                                // Go-back-N: later acks of this window are ignored; replay restarts from the outbox.
                                var baselineSequence = await _outbox.GetLatestPendingSequenceAsync(ct);
                                if (ack.ExpectedSequence < batch.Sequence &&
                                    baselineSequence is long resyncSequence &&
                                    resyncSequence >= batch.Sequence &&
                                    await TrySendResyncBaselineAsync(resyncSequence, ct))
                                {
                                    var discarded = await _outbox.DeleteThroughSequenceAsync(resyncSequence, ct);
                                    _logger.LogWarning(
                                        "LunaLink Client: Resync superseded {Count} pending outbox batches through sequence {Sequence}.",
                                        discarded,
                                        resyncSequence);
                                    _lastSuccessfulSync = DateTimeOffset.UtcNow;
                                    break;
                                }

                                throw new InvalidOperationException(ack.Error ?? $"Master expected sequence {ack.ExpectedSequence}.");
                            }
                            await _outbox.DeleteBatchAsync(batch.Id, ct); // ACK is the only deletion path.
                            LunaLinkTelemetry.BatchesAcked.Add(1);
                            _lastSuccessfulSync = DateTimeOffset.UtcNow;
                        }
                    }
                    finally
                    {
                        foreach (var (batch, _, _) in inFlight) _pendingDeltaAcks.TryRemove(batch.Sequence, out _);
                    }
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    _logger.LogWarning(ex, "LunaLink Client: Batch sequence {Sequence} was not acknowledged.", first.Sequence);
                    var seconds = Math.Min(_options.MaxRetryDelaySeconds, Math.Pow(2, Math.Min(first.Attempts, 10)));
                    await Task.Delay(TimeSpan.FromSeconds(seconds), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
            }
            _logger.LogDebug("LunaLink Client: Ordered outbox replay finished.");
        }
        finally { _replayLock.Release(); }
    }

    private TagDeltaMessage ToWire(LunaLinkOutboxBatch batch)
    {
        var deltas = batch.Deltas;
        if (!_granted.Arrays && deltas.Any(d => LunaLinkValueEncoder.IsArrayType((LunaLinkDataType)d.DataType)))
        {
            // Spec section 5.3: an older master would decode arrays as text.
            _logger.LogWarning("LunaLink Client: Master does not support arrays-v1; array and blob values of batch {Sequence} are dropped.",
                batch.Sequence);
            deltas = deltas.Where(d => !LunaLinkValueEncoder.IsArrayType((LunaLinkDataType)d.DataType)).ToArray();
        }
        var events = batch.Events;
        if (events is { Length: > 0 } && !_granted.Events)
        {
            // Events only enter the outbox for an events-v1 master; a later master without it would drop them.
            _logger.LogError("LunaLink Client: Master does not support events-v1; {Count} events in batch {Sequence} cannot be delivered.",
                events.Length, batch.Sequence);
            events = null;
        }
        return new TagDeltaMessage
        {
            Deltas = deltas,
            BatchTimestampMs = batch.CreatedAtMs,
            NodeSequence = batch.Sequence,
            Events = events
        };
    }

    private async Task<bool> TrySendResyncBaselineAsync(long sequence, CancellationToken ct)
    {
        var connection = _connection;
        if (connection?.IsAlive != true || !_registered) return false;

        var snapshot = await _callback.GetSnapshotAsync(null, ct);
        // Spec section 8.7: events cannot be rebuilt from state, so the baseline carries them.
        var events = _granted.Events ? await _outbox.GetEventsThroughSequenceAsync(sequence, ct) : [];
        if (snapshot.Count == 0 && events.Length == 0)
        {
            _logger.LogError(
                "LunaLink Client: Cannot recover sequence gap because the local full-state snapshot is empty.");
            return false;
        }

        var deltas = snapshot.Select(tag => new TagDeltaItem
        {
            TagId = LunaLinkSerializer.GuidToBytes(tag.TagId),
            TagName = tag.TagName,
            ValueBytes = LunaLinkValueEncoder.Encode(tag.Value, tag.DataType),
            Quality = (byte)tag.Quality,
            TimestampMs = tag.Timestamp.ToUnixTimeMilliseconds(),
            DataType = (byte)tag.DataType
        }).Where(d => _granted.Arrays || !LunaLinkValueEncoder.IsArrayType((LunaLinkDataType)d.DataType)).ToArray();

        var waiter = new TaskCompletionSource<TagDeltaAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingDeltaAcks[sequence] = waiter;
        try
        {
            _logger.LogWarning(
                "LunaLink Client: Sending full-state resync baseline with {Count} tags at sequence {Sequence}.",
                deltas.Length,
                sequence);
            LunaLinkTelemetry.ResyncsSent.Add(1);
            await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.TagDelta, new TagDeltaMessage
            {
                Deltas = deltas,
                BatchTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                NodeSequence = sequence,
                IsResyncBaseline = true,
                Events = events.Length > 0 ? events : null
            }), ct);

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(_options.AckTimeoutSeconds));
            var ack = await waiter.Task.WaitAsync(timeout.Token);
            if (!ack.Accepted)
            {
                _logger.LogError(
                    "LunaLink Client: Master rejected full-state resync baseline at sequence {Sequence}: {Error}",
                    sequence,
                    ack.Error);
                return false;
            }

            _logger.LogWarning(
                "LunaLink Client: Full-state resync completed at sequence {Sequence}; ordered replay will continue.",
                sequence);
            return true;
        }
        finally { _pendingDeltaAcks.TryRemove(sequence, out _); }
    }

    private async Task OnFrameReceived(LunaLinkConnection connection, LunaLinkFrame frame, CancellationToken ct)
    {
        try
        {
            await DispatchAsync(connection, frame, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "LunaLink Client: Error processing {Type}.", frame.MessageType);
        }
    }

    private async Task DispatchAsync(LunaLinkConnection connection, LunaLinkFrame frame, CancellationToken ct)
    {
        // Until HelloAck accepted the session, only the handshake answer and errors are meaningful.
        // In particular no write command is executed before the master is authenticated (TLS) and has accepted us.
        if (!_registered && frame.MessageType is not (LunaLinkMessageType.HelloAck or LunaLinkMessageType.Error or LunaLinkMessageType.Pong))
        {
            _logger.LogWarning("LunaLink Client: Ignored {Type} received before the session was established.", frame.MessageType);
            return;
        }

        switch (frame.MessageType)
        {
            case LunaLinkMessageType.HelloAck:
                // HelloAck is never compressed with the portable container.
                var ack = LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Payload, frame.Flags);
                if (ack.Accepted)
                {
                    _granted = LunaLinkCapabilities.ParseGranted(ack.Capabilities, _options);
                    connection.PeerCapabilities = _granted;
                    connection.ReceiveLz4Block = _granted.Lz4Block;
                    connection.ReceiveNoCrc = _granted.NoCrc;
                    _heartbeatIntervalSeconds = ack.HeartbeatIntervalSeconds > 0 ? ack.HeartbeatIntervalSeconds : 5;
                    _registered = true;
                    _logger.LogInformation("LunaLink Client: Registered as '{NodeId}' with master (window {Window}, capabilities: {Caps}).",
                        ack.AssignedNodeId, _granted.Window, string.Join(" ", ack.Capabilities));
                    if (LunaLinkCapabilities.RequestsRestrictions(_options) &&
                        !ack.Capabilities.Contains(LunaLinkCapabilities.NegotiationV1))
                        _logger.LogWarning(
                            "LunaLink Client: Master does not support capability negotiation; it may send compressed or larger frames than requested.");

                    if (_granted.Events)
                    {
                        var moved = await _outbox.MovePendingEventsToOutboxAsync(ct);
                        if (moved > 0) _logger.LogInformation("LunaLink Client: {Count} queued events moved into the outbox.", moved);
                    }
                    else if (await _outbox.GetPendingEventCountAsync(ct) > 0)
                        _logger.LogWarning("LunaLink Client: Master does not support events-v1; queued events stay on the node.");

                    _ = Task.Run(() => ReplayOutboxAsync(ct), CancellationToken.None);
                    if (_options.HistorySyncMode == LunaLinkHistorySyncMode.Parallel)
                        _ = Task.Run(() => SyncHistoryAsync(ct), CancellationToken.None);
                    else if (_options.HistorySyncMode == LunaLinkHistorySyncMode.Discard)
                        SaveHistoryCursor(new LunaLinkHistoryCursor(DateTimeOffset.UtcNow, Guid.Empty));

                    // 1. Request initial snapshot from Master to prevent data divergence
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            _logger.LogInformation("LunaLink Client: Requesting initial snapshot...");
                            await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.SnapshotReq,
                                new SnapshotReqMessage { TagIds = null }), ct);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "LunaLink Client: Failed to request snapshot.");
                        }
                    }, ct);

                    // 2. Subscribe to all local tags on the Master to receive filtered live updates
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            var snapshot = await _callback.GetSnapshotAsync(null, ct);
                            if (snapshot.Count > 0)
                            {
                                _logger.LogInformation("LunaLink Client: Subscribing to {Count} local tags on Master...", snapshot.Count);
                                var byteIds = snapshot.Select(t => LunaLinkSerializer.GuidToBytes(t.TagId)).ToArray();
                                await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.Subscribe,
                                    new SubscribeMessage { TagIds = byteIds }), ct);
                            }
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "LunaLink Client: Failed to send subscriptions.");
                        }
                    }, ct);
                }
                else
                {
                    _logger.LogError("LunaLink Client: Master rejected registration: {Reason}", ack.RejectReason);
                    if (ack.RejectReason?.StartsWith("leased-by-other-master", StringComparison.Ordinal) == true)
                        _advanceEndpoint = true;
                    _ = Task.Run(async () => await connection.DisposeAsync());
                }
                break;

            case LunaLinkMessageType.TagWriteCmd:
                var cmd = connection.Decode<TagWriteCmdMessage>(frame);
                await HandleWriteCommand(connection, cmd, ct);
                break;

            case LunaLinkMessageType.TagDeltaAck:
                var deltaAck = connection.Decode<TagDeltaAckMessage>(frame);
                if (_pendingDeltaAcks.TryGetValue(deltaAck.NodeSequence, out var pendingAck))
                    pendingAck.TrySetResult(deltaAck);
                break;

            case LunaLinkMessageType.HistoryBatchAck:
                var historyAck = connection.Decode<HistoryBatchAckMessage>(frame);
                if (_pendingHistoryAcks.TryGetValue(historyAck.BatchId, out var pendingHistoryAck))
                    pendingHistoryAck.TrySetResult(historyAck);
                break;

            case LunaLinkMessageType.SnapshotResp:
                var snap = connection.Decode<SnapshotRespMessage>(frame);
                await ApplyValuesAsync(snap.Tags);
                break;

            case LunaLinkMessageType.TagDelta:
                // Spec section 7.3: values of subscribed tags owned by other nodes.
                if (!_options.AcceptMasterDeltas) break;
                var masterDelta = connection.Decode<TagDeltaMessage>(frame);
                await ApplyValuesAsync(masterDelta.Deltas);
                break;

            case LunaLinkMessageType.BrowseReq:
                await HandleBrowseAsync(connection, connection.Decode<BrowseReqMessage>(frame), ct);
                break;

            case LunaLinkMessageType.EventAck:
                var eventAck = connection.Decode<EventAckMessage>(frame);
                await _callback.OnEventAcknowledgedAsync(new LunaLinkEventAck(
                    eventAck.EventId is { Length: 16 } id ? new Guid(id) : Guid.Empty,
                    eventAck.AckedBy,
                    DateTimeOffset.FromUnixTimeMilliseconds(eventAck.AckedAtMs),
                    eventAck.Comment), ct);
                break;

            case LunaLinkMessageType.Error:
                var error = connection.Decode<ErrorMessage>(frame);
                _logger.LogWarning("LunaLink Client: Master reported error {Code} ({Name}): {Message}",
                    error.Code, Enum.IsDefined(typeof(LunaLinkErrorCode), error.Code) ? ((LunaLinkErrorCode)error.Code).ToString() : "unknown",
                    error.Message);
                break;

            case LunaLinkMessageType.Pong:
                var pong = connection.Decode<PongMessage>(frame);
                var latencyMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - pong.EchoTimestampMs;
                _logger.LogDebug("LunaLink Client: RTT {Latency}ms", latencyMs);
                break;

            case LunaLinkMessageType.HeartbeatAck:
                break;
        }
    }

    private async Task ApplyValuesAsync(IEnumerable<TagDeltaItem> items)
    {
        foreach (var tag in items)
        {
            var tagId = LunaLinkSerializer.BytesToGuid(tag.TagId);
            var value = LunaLinkValueEncoder.Decode(tag.ValueBytes, (LunaLinkDataType)tag.DataType);
            await _callback.ProcessDataPointAsync(tagId, tag.TagName, value, (LunaLinkQuality)tag.Quality,
                DateTimeOffset.FromUnixTimeMilliseconds(tag.TimestampMs), (LunaLinkDataType)tag.DataType);
        }
    }

    // Spec section 7.19: answer with one page of the tag inventory.
    private async Task HandleBrowseAsync(LunaLinkConnection connection, BrowseReqMessage req, CancellationToken ct)
    {
        var resp = new BrowseRespMessage { RequestId = req.RequestId };
        try
        {
            var inventory = await _callback.GetInventoryAsync(ct);
            var tags = inventory.Tags
                .Where(t => req.PathPrefix == null || (t.Path ?? t.Name).StartsWith(req.PathPrefix, StringComparison.Ordinal))
                .ToList();
            var offset = Math.Clamp(req.Offset, 0, tags.Count);
            var max = req.MaxItems > 0 ? req.MaxItems : 500;
            var page = new List<LunaLinkTagInventory>();
            var budget = LunaLinkFrame.MaxPayloadSize - 256;
            var used = 0;
            for (var i = offset; i < tags.Count && page.Count < max; i++)
            {
                var size = MessagePack.MessagePackSerializer.Serialize(tags[i]).Length;
                if (used + size > budget && page.Count > 0) break;
                page.Add(tags[i]);
                used += size;
            }
            resp.Tags = [.. page];
            resp.NextOffset = offset + page.Count;
            resp.HasMore = resp.NextOffset < tags.Count;
        }
        catch (Exception ex)
        {
            resp.Error = ex.Message.Length <= 200 ? ex.Message : ex.Message[..200];
        }
        await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.BrowseResp, resp), ct);
    }

    private async Task SyncHistoryAsync(CancellationToken ct)
    {
        if (!await _historySyncLock.WaitAsync(0, ct)) return;
        try
        {
            var cursor = LoadHistoryCursor();
            _historySyncError = null;
            _historySyncActive = true;
            var total = await _callback.CountHistorySamplesAsync(null, ct);
            var remaining = await _callback.CountHistorySamplesAsync(cursor, ct);
            Interlocked.Exchange(ref _historyTotalSamples, total);
            Interlocked.Exchange(ref _historyRemainingSamples, remaining);
            Interlocked.Exchange(ref _historySyncedSamples, Math.Max(0, total - remaining));
            while (!ct.IsCancellationRequested && _registered && _connection?.IsAlive == true)
            {
                var connection = _connection;
                var batch = await _callback.GetHistoryBatchAsync(
                    cursor, Math.Clamp(_options.HistoryBatchSize, 100, 10_000), ct);
                if (batch.Samples.Count == 0) break;

                var batchId = Guid.NewGuid().ToString("N");
                var message = new HistoryBatchMessage
                {
                    BatchId = batchId,
                    Samples = batch.Samples.Select(sample => new TagDeltaItem
                    {
                        TagId = LunaLinkSerializer.GuidToBytes(sample.TagId),
                        TagName = sample.TagName,
                        ValueBytes = LunaLinkValueEncoder.Encode(sample.Value, sample.DataType),
                        Quality = (byte)sample.Quality,
                        TimestampMs = sample.Timestamp.ToUnixTimeMilliseconds(),
                        DataType = (byte)sample.DataType
                    }).ToArray(),
                    CursorTimestampMs = batch.Cursor.Timestamp.ToUnixTimeMilliseconds(),
                    CursorTagId = LunaLinkSerializer.GuidToBytes(batch.Cursor.TagId),
                    HasMore = batch.HasMore
                };
                var waiter = new TaskCompletionSource<HistoryBatchAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
                _pendingHistoryAcks[batchId] = waiter;
                try
                {
                    await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.HistoryBatch, message), ct);
                    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    timeout.CancelAfter(TimeSpan.FromSeconds(_options.AckTimeoutSeconds * 2));
                    var ack = await waiter.Task.WaitAsync(timeout.Token);
                    if (!ack.Accepted) throw new InvalidOperationException(ack.Error ?? "History batch rejected.");
                    cursor = batch.Cursor;
                    SaveHistoryCursor(cursor);
                    Interlocked.Add(ref _historySyncedSamples, batch.Samples.Count);
                    Interlocked.Add(ref _historyRemainingSamples, -Math.Min(
                        Interlocked.Read(ref _historyRemainingSamples), batch.Samples.Count));
                    _logger.LogInformation(
                        "LunaLink Client: Historian sync acknowledged {Count} samples through {Timestamp}.",
                        batch.Samples.Count, cursor.Timestamp);
                }
                finally { _pendingHistoryAcks.TryRemove(batchId, out _); }

                if (!batch.HasMore) break;
                await Task.Delay(Math.Max(0, _options.HistoryBatchDelayMilliseconds), ct)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            _historySyncError = ex.Message;
            _logger.LogWarning(ex, "LunaLink Client: Background historian sync paused; it will resume after reconnect.");
        }
        finally
        {
            _historySyncActive = false;
            _historySyncLock.Release();
        }
    }

    private double GetHistorySyncPercent()
    {
        var total = Interlocked.Read(ref _historyTotalSamples);
        if (total <= 0) return 100;
        var synced = Interlocked.Read(ref _historySyncedSamples);
        return Math.Clamp(synced * 100d / total, 0, 100);
    }

    private LunaLinkHistoryCursor LoadHistoryCursor()
    {
        var path = _options.HistorySyncStatePath;
        if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
            return new LunaLinkHistoryCursor(DateTimeOffset.UnixEpoch, Guid.Empty);
        var parts = File.ReadAllText(path).Split('|');
        return parts.Length == 2 && long.TryParse(parts[0], out var ms) && Guid.TryParse(parts[1], out var tagId)
            ? new LunaLinkHistoryCursor(DateTimeOffset.FromUnixTimeMilliseconds(ms), tagId)
            : new LunaLinkHistoryCursor(DateTimeOffset.UnixEpoch, Guid.Empty);
    }

    private void SaveHistoryCursor(LunaLinkHistoryCursor cursor)
    {
        var path = _options.HistorySyncStatePath;
        if (string.IsNullOrWhiteSpace(path)) return;
        Directory.CreateDirectory(Path.GetDirectoryName(path) ?? ".");
        var temp = path + ".tmp";
        File.WriteAllText(temp, $"{cursor.Timestamp.ToUnixTimeMilliseconds()}|{cursor.TagId:D}");
        File.Move(temp, path, true);
    }

    private string CommandDatabasePath => _options.CommandStatePath ?? LunaLinkPaths.DataFile("commands.db");

    private void InitializeNodeIdentity()
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(CommandDatabasePath))!);
        using var db = new Microsoft.Data.Sqlite.SqliteConnection(
            new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder { DataSource = CommandDatabasePath }.ToString());
        db.Open();
        using var command = db.CreateCommand();
        command.CommandText = "CREATE TABLE IF NOT EXISTS identity(id TEXT PRIMARY KEY); CREATE TABLE IF NOT EXISTS commands(id TEXT PRIMARY KEY, status INTEGER NOT NULL); INSERT INTO identity(id) SELECT lower(hex(randomblob(16))) WHERE NOT EXISTS(SELECT 1 FROM identity); SELECT id FROM identity LIMIT 1;";
        var persistedId = (string)command.ExecuteScalar()!;
        if (string.IsNullOrWhiteSpace(_options.NodeId)) _options.NodeId = persistedId;
    }

    private async Task HandleWriteCommand(LunaLinkConnection connection, TagWriteCmdMessage cmd, CancellationToken ct)
    {
        var tagId = cmd.QueryOnly ? Guid.Empty : LunaLinkSerializer.BytesToGuid(cmd.TagId);
        var value = cmd.QueryOnly ? null : LunaLinkValueEncoder.Decode(cmd.ValueBytes, (LunaLinkDataType)cmd.DataType);

        _logger.LogInformation("LunaLink Client: Routing write command for tag {TagId}...", tagId);

        var status = LunaLinkWriteStatus.Unknown;
        string? error = null;
        if (string.IsNullOrWhiteSpace(cmd.CommandId))
        {
            status = await _callback.WriteTagAsync(tagId, cmd.TagName, value, ct)
                ? LunaLinkWriteStatus.Succeeded : LunaLinkWriteStatus.Failed;
        }
        else
        {
            await using var db = new Microsoft.Data.Sqlite.SqliteConnection(
                new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder { DataSource = CommandDatabasePath }.ToString());
            await db.OpenAsync(ct);
            using var transaction = db.BeginTransaction(deferred: false);
            using var read = db.CreateCommand();
            read.Transaction = transaction;
            read.CommandText = "SELECT status FROM commands WHERE id=$id";
            read.Parameters.AddWithValue("$id", cmd.CommandId);
            var saved = await read.ExecuteScalarAsync(ct);
            if (saved != null) status = (LunaLinkWriteStatus)Convert.ToInt32(saved);
            else if (!cmd.QueryOnly)
            {
                status = cmd.ExpiresAtMs <= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                    ? LunaLinkWriteStatus.Expired : LunaLinkWriteStatus.Unknown;
                read.CommandText = "INSERT INTO commands(id,status) VALUES($id,$status)";
                read.Parameters.AddWithValue("$status", (int)status);
                await read.ExecuteNonQueryAsync(ct);
            }
            transaction.Commit();
            if (saved == null && !cmd.QueryOnly && status == LunaLinkWriteStatus.Unknown)
            {
                try
                {
                    status = await _callback.WriteTagAsync(tagId, cmd.TagName, value, ct)
                        ? LunaLinkWriteStatus.Succeeded : LunaLinkWriteStatus.Failed;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Write command {CommandId} outcome is unknown", cmd.CommandId);
                }
                read.Transaction = null;
                read.CommandText = "UPDATE commands SET status=$status WHERE id=$id";
                read.Parameters["$status"].Value = (int)status;
                await read.ExecuteNonQueryAsync(CancellationToken.None);
            }
        }
        bool success = status == LunaLinkWriteStatus.Succeeded;
        if (!success) error = status.ToString();

        // Respond with ACK
        if (connection.IsAlive)
        {
            await connection.SendAsync(connection.BuildMessageFrame(LunaLinkMessageType.TagWriteAck, new TagWriteAckMessage
            {
                SeqRef = cmd.SeqRef,
                CommandId = cmd.CommandId,
                Status = status,
                Success = success,
                ErrorMessage = error
            }), ct);
        }
    }

    private bool ValidateServerCertificate(object sender, X509Certificate? cert, X509Chain? chain, SslPolicyErrors errors)
    {
        if (!string.IsNullOrWhiteSpace(_options.PinnedServerCertificateSha256))
        {
            if (cert == null) return false;
            var pin = _options.PinnedServerCertificateSha256!.Replace(":", "").Replace(" ", "");
            var actual = Convert.ToHexString(SHA256.HashData(cert.GetRawCertData()));
            if (!string.Equals(pin, actual, StringComparison.OrdinalIgnoreCase)) return false;
            // A pinned certificate is trusted even if it is self-signed, but the name must still match.
            if (!_options.ValidateServerCertificate) return true;
            return (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == SslPolicyErrors.None;
        }
        if (!_options.ValidateServerCertificate) return true;
        return errors == SslPolicyErrors.None;
    }

    private float GetCpuPercent()
    {
        var now = DateTime.UtcNow;
        var process = System.Diagnostics.Process.GetCurrentProcess();
        var currentProcessorTime = process.TotalProcessorTime;

        if (_lastCpuTime == DateTime.MinValue)
        {
            _lastCpuTime = now;
            _lastProcessorTime = currentProcessorTime;
            return 0f;
        }

        var elapsed = now - _lastCpuTime;
        var cpuUsed = currentProcessorTime - _lastProcessorTime;

        _lastCpuTime = now;
        _lastProcessorTime = currentProcessorTime;

        if (elapsed.TotalMilliseconds <= 0) return 0f;

        // Process CPU usage approx (normalized by core count)
        var percent = (float)(cpuUsed.TotalMilliseconds / (elapsed.TotalMilliseconds * Environment.ProcessorCount)) * 100f;
        return Math.Clamp(percent, 0.1f, 100f); // 0.1 minimum to show some "life"
    }
}
