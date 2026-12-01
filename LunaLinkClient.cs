using System;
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
using System.Net.Http;
using System.Net.NetworkInformation;
using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LunaLink;

/// <summary>
/// LunaLink Node Client: connects to a Master and streams tag deltas.
/// Runs as a BackgroundService on edge nodes.
/// Handles reconnection, heartbeat, and offline outbox replay.
/// </summary>
public sealed class LunaLinkClient : BackgroundService, ILunaLinkClient
{
    private readonly ILogger<LunaLinkClient> _logger;
    private readonly LunaLinkOptions _options;
    private readonly ILunaLinkClientCallback _callback;
    private readonly LunaLinkOutbox _outbox;
    private LunaLinkConnection? _connection;
    private bool _registered;
    private readonly SemaphoreSlim _replayLock = new(1, 1);
    private readonly SemaphoreSlim _reconfigureLock = new(1, 1);
    private readonly ConcurrentDictionary<long, TaskCompletionSource<TagDeltaAckMessage>> _pendingDeltaAcks = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource<HistoryBatchAckMessage>> _pendingHistoryAcks = new();
    private readonly SemaphoreSlim _historySyncLock = new(1, 1);

    private readonly ConcurrentDictionary<Guid, bool> _seenTags = new();
    private bool _isLicenseValid = false;
    private DateTimeOffset? _lastSuccessfulValidationTime = null;
    private static readonly HttpClient _httpClient = new HttpClient();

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

    public bool IsConnected => _connection?.IsAlive ?? false;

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
            if (_connection is not null)
            {
                await _connection.DisposeAsync();
                _connection = null;
            }

            await StopAsync(cancellationToken);
            _registered = false;
            foreach (var pending in _pendingDeltaAcks.Values)
                pending.TrySetCanceled(cancellationToken);
            _pendingDeltaAcks.Clear();

            configure(_options);
            _options.LoadCertificates();

            await StartAsync(CancellationToken.None);
            _logger.LogInformation(
                "LunaLink Client reconfigured. Target: {Host}:{Port}",
                _options.MasterHost,
                _options.Port);
        }
        finally
        {
            _reconfigureLock.Release();
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        InitializeNodeIdentity();
        await _outbox.InitializeAsync(stoppingToken);
        _logger.LogInformation("LunaLink Client started. Target: {Host}:{Port}", _options.MasterHost, _options.Port);

        // Start periodic license validation task
        _ = Task.Run(() => LicenseValidationLoop(stoppingToken), stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                _logger.LogInformation("LunaLink: Attempting to connect to Master at {Host}:{Port}...", _options.MasterHost, _options.Port);
                await ConnectAndRunAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                var msg = ex is SocketException ? "Master not reachable" : ex.Message;
                _logger.LogWarning("LunaLink: Connection failed ({Message}). Retrying in {Delay}s...", msg, _options.ReconnectDelaySeconds);
                _registered = false;

                await Task.Delay(TimeSpan.FromSeconds(_options.ReconnectDelaySeconds), stoppingToken)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private async Task ConnectAndRunAsync(CancellationToken ct)
    {
        // The socket and connection belong to this attempt. They are closed however it ends (stop, failed
        // handshake, dropped link), so a stopped client never leaves the master believing the node is online.
        using var tcp = new TcpClient();
        LunaLinkConnection? connection = null;
        try
        {
            connection = await ConnectAsync(tcp, ct);
            while (connection.IsAlive && !ct.IsCancellationRequested)
                await Task.Delay(500, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        finally
        {
            _registered = false;
            if (connection != null) await connection.DisposeAsync();
        }
    }

    private async Task<LunaLinkConnection> ConnectAsync(TcpClient tcp, CancellationToken ct)
    {
        await tcp.ConnectAsync(_options.MasterHost!, _options.Port, ct);

        Stream stream = tcp.GetStream();
        if (_options.UseTls)
        {
            var ssl = new SslStream(stream, false, ValidateServerCertificate);
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = _options.MasterHost,
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13,
                ClientCertificates = _options.ClientCertificate != null
                    ? [_options.ClientCertificate] : null
            }, ct);
            stream = ssl;
        }

        var connection = new LunaLinkConnection(stream, _options.MasterHost!, _logger)
        {
            MaxReceivePayloadBytes = Math.Clamp(_options.MaxReceivePayloadBytes,
                LunaLinkCapabilities.MinMaxPayloadBytes, LunaLinkFrame.MaxPayloadSize)
        };
        _connection = connection;
        _connectedAt = DateTimeOffset.UtcNow;
        if (_hasConnected) Interlocked.Increment(ref _reconnectCount);
        _hasConnected = true;
        connection.FrameReceived += frame => OnFrameReceived(frame, ct);
        connection.Disconnected += () =>
        {
            _registered = false;
            _logger.LogWarning("LunaLink Client: Disconnected from master.");
        };
        connection.Start();

        // Register with master
        await SendHelloAsync(ct);

        // Start loops
        _ = Task.Run(() => HeartbeatLoop(ct), ct);
        _ = Task.Run(() => ChaosLoop(ct), ct);
        return connection;
    }

    private async Task SendHelloAsync(CancellationToken ct)
    {
        var (payload, flags) = LunaLinkSerializer.Serialize(new HelloMessage
        {
            NodeId = _options.NodeId,
            NodeName = _options.NodeName,
            Version = typeof(LunaLinkClient).Assembly.GetName().Version?.ToString() ?? "1.0.0",
            Capabilities = LunaLinkCapabilities.BuildNodeCapabilities(_options),
            TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            AuthToken = _options.AuthToken
        });

        var frame = _connection!.BuildFrame(LunaLinkMessageType.Hello, payload, flags);
        await _connection.SendAsync(frame, ct);
    }

    private async Task ChaosLoop(CancellationToken ct)
    {
        if (!_options.IsChaosMode) return;

        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(30), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

            if (_connection?.IsAlive == true)
            {
                _logger.LogCritical("🔥 CHAOS MODE: Dropping LunaLink connection for 10 seconds to test outbox buffering!");
                await _connection.DisposeAsync(); // Force hard disconnect
                await Task.Delay(TimeSpan.FromSeconds(10), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private async Task HeartbeatLoop(CancellationToken ct)
    {
        while (_connection?.IsAlive == true && !ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (!_connection?.IsAlive == true) break;

            try
            {
                var deviceCount = await _callback.GetConnectedDeviceCountAsync(ct);
                var inventory = await _callback.GetInventoryAsync(ct);
                var outbox = await _outbox.GetStatsAsync(ct);

                var (payload, flags) = LunaLinkSerializer.Serialize(new HeartbeatMessage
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
                });
                var frame = _connection!.BuildFrame(LunaLinkMessageType.Heartbeat, payload, flags);
                await _connection.SendAsync(frame, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "LunaLink Client: Heartbeat send failed.");
            }
        }
    }

    public async Task SendTagDeltaAsync(IEnumerable<(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)> deltas, CancellationToken ct = default)
    {
        var allowedDeltas = new List<TagDeltaItem>();
        foreach (var d in deltas)
        {
            if (_seenTags.ContainsKey(d.tagId))
            {
                allowedDeltas.Add(new TagDeltaItem
                {
                    TagId = LunaLinkSerializer.GuidToBytes(d.tagId),
                    TagName = d.tagName,
                    ValueBytes = LunaLinkValueEncoder.Encode(d.value, d.dataType),
                    Quality = (byte)d.quality,
                    TimestampMs = d.timestamp.ToUnixTimeMilliseconds(),
                    DataType = (byte)d.dataType
                });
            }
            else if (_seenTags.Count < 50 || _isLicenseValid)
            {
                _seenTags.TryAdd(d.tagId, true);
                allowedDeltas.Add(new TagDeltaItem
                {
                    TagId = LunaLinkSerializer.GuidToBytes(d.tagId),
                    TagName = d.tagName,
                    ValueBytes = LunaLinkValueEncoder.Encode(d.value, d.dataType),
                    Quality = (byte)d.quality,
                    TimestampMs = d.timestamp.ToUnixTimeMilliseconds(),
                    DataType = (byte)d.dataType
                });
            }
            else
            {
                var warnMsg = $"LunaLink License Warning: Tag '{d.tagId}' ignored. Freemium mode is limited to 50 unique tags. Register a license key from lunasoft.az to support unlimited tags.";
                _logger.LogWarning(warnMsg);
                System.Diagnostics.Debug.WriteLine(warnMsg);
            }
        }

        if (allowedDeltas.Count == 0) return;
        var deltaItems = allowedDeltas.ToArray();

        if (!_isLicenseValid && (_connection?.IsAlive != true || !_registered))
        {
            _logger.LogWarning(
                "LunaLink Client: Telemetry was not queued because the client is offline and persistent outbox is unavailable in Freemium mode.");
            return;
        }

        // Persist first. The batch remains on disk until the master confirms application processing.
        await _outbox.EnqueueBatchAsync(deltaItems, ct);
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
                var batch = (await _outbox.GetPendingSequenceBatchesAsync(1, ct)).FirstOrDefault();
                if (batch == null) break;

                try
                {
                    if (_options.HistorySyncMode != LunaLinkHistorySyncMode.Full &&
                        _options.OutboxReplayCollapseThreshold > 0 &&
                        await _outbox.GetPendingCountAsync(ct) >= _options.OutboxReplayCollapseThreshold)
                    {
                        var latestSequence = await _outbox.GetLatestPendingSequenceAsync(ct);
                        if (latestSequence is long baselineSequence &&
                            baselineSequence > batch.Sequence &&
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

                    await _outbox.MarkAttemptAsync(batch.Id, ct);
                    var waiter = new TaskCompletionSource<TagDeltaAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
                    if (!_pendingDeltaAcks.TryAdd(batch.Sequence, waiter)) return;
                    var (payload, flags) = LunaLinkSerializer.Serialize(new TagDeltaMessage
                    {
                        Deltas = batch.Deltas,
                        BatchTimestampMs = batch.CreatedAtMs,
                        NodeSequence = batch.Sequence
                    });
                    var frame = _connection.BuildFrame(
                        LunaLinkMessageType.TagDelta,
                        payload,
                        flags);
                    await _connection.SendAsync(frame, ct);
                    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    timeout.CancelAfter(TimeSpan.FromSeconds(_options.AckTimeoutSeconds));
                    var ack = await waiter.Task.WaitAsync(timeout.Token);
                    if (!ack.Accepted)
                    {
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
                            continue;
                        }

                        throw new InvalidOperationException(ack.Error ?? $"Master expected sequence {ack.ExpectedSequence}.");
                    }
                    await _outbox.DeleteBatchAsync(batch.Id, ct); // ACK is the only deletion path.
                    _lastSuccessfulSync = DateTimeOffset.UtcNow;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "LunaLink Client: Batch sequence {Sequence} was not acknowledged.", batch.Sequence);
                    var seconds = Math.Min(_options.MaxRetryDelaySeconds, Math.Pow(2, Math.Min(batch.Attempts, 10)));
                    await Task.Delay(TimeSpan.FromSeconds(seconds), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
                finally { _pendingDeltaAcks.TryRemove(batch.Sequence, out _); }
            }
            _logger.LogDebug("LunaLink Client: Ordered outbox replay finished.");
        }
        finally { _replayLock.Release(); }
    }

    private async Task<bool> TrySendResyncBaselineAsync(long sequence, CancellationToken ct)
    {
        var connection = _connection;
        if (connection?.IsAlive != true || !_registered) return false;

        var snapshot = await _callback.GetSnapshotAsync(null, ct);
        if (snapshot.Count == 0)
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
        }).ToArray();

        var waiter = new TaskCompletionSource<TagDeltaAckMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingDeltaAcks[sequence] = waiter;
        try
        {
            var (payload, flags) = LunaLinkSerializer.Serialize(new TagDeltaMessage
            {
                Deltas = deltas,
                BatchTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                NodeSequence = sequence,
                IsResyncBaseline = true
            });

            _logger.LogWarning(
                "LunaLink Client: Sending full-state resync baseline with {Count} tags at sequence {Sequence}.",
                deltas.Length,
                sequence);
            await connection.SendAsync(
                connection.BuildFrame(LunaLinkMessageType.TagDelta, payload, flags),
                ct);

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

    private async Task OnFrameReceived(LunaLinkFrame frame, CancellationToken ct)
    {
        switch (frame.MessageType)
        {
            case LunaLinkMessageType.HelloAck:
                var ack = LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Payload, frame.Flags);
                if (ack.Accepted)
                {
                    _registered = true;
                    _logger.LogInformation("LunaLink Client: Registered as '{NodeId}' with master.", ack.AssignedNodeId);
                    if (LunaLinkCapabilities.RequestsRestrictions(_options) &&
                        !ack.Capabilities.Contains(LunaLinkCapabilities.NegotiationV1))
                        _logger.LogWarning(
                            "LunaLink Client: Master does not support capability negotiation; it may send compressed or larger frames than requested.");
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
                            var conn = _connection;
                            if (conn != null)
                            {
                                _logger.LogInformation("LunaLink Client: Requesting initial snapshot...");
                                var (snapReqPayload, snapReqFlags) = LunaLinkSerializer.Serialize(new SnapshotReqMessage { TagIds = null });
                                var snapReqFrame = conn.BuildFrame(LunaLinkMessageType.SnapshotReq, snapReqPayload, snapReqFlags);
                                await conn.SendAsync(snapReqFrame, ct);
                            }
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
                            var conn = _connection;
                            if (conn != null)
                            {
                                var snapshot = await _callback.GetSnapshotAsync(null, ct);
                                if (snapshot.Count > 0)
                                {
                                    _logger.LogInformation("LunaLink Client: Subscribing to {Count} local tags on Master...", snapshot.Count);
                                    var byteIds = snapshot.Select(t => LunaLinkSerializer.GuidToBytes(t.TagId)).ToArray();
                                    var (subPayload, subFlags) = LunaLinkSerializer.Serialize(new SubscribeMessage { TagIds = byteIds });
                                    var subFrame = conn.BuildFrame(LunaLinkMessageType.Subscribe, subPayload, subFlags);
                                    await conn.SendAsync(subFrame, ct);
                                }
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
                    if (_connection != null)
                    {
                        _ = Task.Run(async () => {
                            await _connection.DisposeAsync();
                        });
                    }
                }
                break;

            case LunaLinkMessageType.TagWriteCmd:
                var cmd = LunaLinkSerializer.Deserialize<TagWriteCmdMessage>(frame.Payload, frame.Flags);
                await HandleWriteCommand(cmd, ct);
                break;

            case LunaLinkMessageType.TagDeltaAck:
                var deltaAck = LunaLinkSerializer.Deserialize<TagDeltaAckMessage>(frame.Payload, frame.Flags);
                if (_pendingDeltaAcks.TryGetValue(deltaAck.NodeSequence, out var pendingAck))
                    pendingAck.TrySetResult(deltaAck);
                break;

            case LunaLinkMessageType.HistoryBatchAck:
                var historyAck = LunaLinkSerializer.Deserialize<HistoryBatchAckMessage>(frame.Payload, frame.Flags);
                if (_pendingHistoryAcks.TryGetValue(historyAck.BatchId, out var pendingHistoryAck))
                    pendingHistoryAck.TrySetResult(historyAck);
                break;

            case LunaLinkMessageType.SnapshotResp:
                var snap = LunaLinkSerializer.Deserialize<SnapshotRespMessage>(frame.Payload, frame.Flags);
                foreach (var tag in snap.Tags)
                {
                    var tagId = LunaLinkSerializer.BytesToGuid(tag.TagId);
                    var value = LunaLinkValueEncoder.Decode(tag.ValueBytes, (LunaLinkDataType)tag.DataType);
                    await _callback.ProcessDataPointAsync(tagId, tag.TagName, value, (LunaLinkQuality)tag.Quality,
                        DateTimeOffset.FromUnixTimeMilliseconds(tag.TimestampMs), (LunaLinkDataType)tag.DataType);
                }
                break;

            case LunaLinkMessageType.Pong:
                var pong = LunaLinkSerializer.Deserialize<PongMessage>(frame.Payload, frame.Flags);
                var latencyMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - pong.EchoTimestampMs;
                _logger.LogDebug("LunaLink Client: RTT {Latency}ms", latencyMs);
                break;

            case LunaLinkMessageType.HeartbeatAck:
                break; // clock sync can be added here
        }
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
                    var (payload, flags) = LunaLinkSerializer.Serialize(message);
                    await _connection.SendAsync(
                        _connection.BuildFrame(LunaLinkMessageType.HistoryBatch, payload, flags), ct);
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

    private string CommandDatabasePath => _options.CommandStatePath ?? Path.Combine(
        Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ?? Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink"), "commands.db");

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

    private async Task HandleWriteCommand(TagWriteCmdMessage cmd, CancellationToken ct)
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
        if (_connection?.IsAlive == true)
        {
            var (payload, flags) = LunaLinkSerializer.Serialize(new TagWriteAckMessage
            {
                SeqRef = cmd.SeqRef,
                CommandId = cmd.CommandId,
                Status = status,
                Success = success,
                ErrorMessage = error
            });
            var frame = _connection.BuildFrame(LunaLinkMessageType.TagWriteAck, payload, flags);
            await _connection.SendAsync(frame, ct);
        }
    }

    private bool ValidateServerCertificate(object sender, X509Certificate? cert, X509Chain? chain, SslPolicyErrors errors)
    {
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

    private static string GetMachineId()
    {
        try
        {
            var mac = NetworkInterface.GetAllNetworkInterfaces()
                .Where(nic => nic.OperationalStatus == OperationalStatus.Up && 
                              nic.NetworkInterfaceType != NetworkInterfaceType.Loopback)
                .Select(nic => nic.GetPhysicalAddress().ToString())
                .FirstOrDefault(address => !string.IsNullOrEmpty(address));
            
            if (!string.IsNullOrEmpty(mac))
                return mac;
        }
        catch { }
        return Environment.MachineName;
    }

    private async Task LicenseValidationLoop(CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(_options.LicenseKey))
        {
            _isLicenseValid = false;
            LogLicenseMessage("LunaLink License: No license key configured. Running in Freemium mode (limit: 50 tags, offline outbox disabled).");
            return;
        }

        // Check if it's an offline signed RSA license key
        if (LunaLinkLicenseVerifier.VerifyLicense(_options.LicenseKey, out var product, out var expiration))
        {
            if (expiration >= DateTime.UtcNow)
            {
                _isLicenseValid = true;
                LogLicenseMessage($"LunaLink License: Offline RSA license verified successfully for '{product}'. Valid until: {expiration:yyyy-MM-dd}. Unlimited features active.");
                return;
            }
            else
            {
                _isLicenseValid = false;
                LogLicenseMessage($"LunaLink License: Offline RSA license for '{product}' expired on {expiration:yyyy-MM-dd}. Running in Freemium mode.", isWarning: true);
                return;
            }
        }

        // Try to load cached license from disk on startup
        if (LoadLicenseCache())
        {
            return;
        }

        LogLicenseMessage("LunaLink License: License key configured. Starting validation...");

        while (!ct.IsCancellationRequested)
        {
            bool stopRetrying = await ValidateLicenseWithServerAsync(ct).ConfigureAwait(false);
            if (stopRetrying)
            {
                break;
            }
            
            // Re-validate/retry every hour if server was unreachable
            await Task.Delay(TimeSpan.FromHours(1), ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private async Task<bool> ValidateLicenseWithServerAsync(CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(_options.LicenseKey))
        {
            _isLicenseValid = false;
            return true;
        }

        if (LunaLinkLicenseVerifier.VerifyLicense(_options.LicenseKey, out var product, out var expiration))
        {
            if (expiration >= DateTime.UtcNow)
            {
                _isLicenseValid = true;
                return true;
            }
            _isLicenseValid = false;
            return true;
        }

        try
        {
            var serverUrl = "https://api.lunasoft.az/";
            var url = serverUrl + "api/v2/licenses/validate-with-machine";

            var requestBody = new Dictionary<string, string>
            {
                { "licenseKey", _options.LicenseKey },
                { "productId", "lunalink" },
                { "machineId", GetMachineId() },
                { "machineName", _options.NodeName ?? "" }
            };

            var json = System.Text.Json.JsonSerializer.Serialize(requestBody);
            using var content = new StringContent(json, System.Text.Encoding.UTF8, "application/json");

            var response = await _httpClient.PostAsync(url, content, ct);
            if (response.IsSuccessStatusCode)
            {
                var responseString = await response.Content.ReadAsStringAsync(ct);
                using var doc = System.Text.Json.JsonDocument.Parse(responseString);
                var root = doc.RootElement;
                
                if (root.TryGetProperty("isValid", out var isValidProp) && isValidProp.GetBoolean())
                {
                    _isLicenseValid = true;
                    _lastSuccessfulValidationTime = DateTimeOffset.UtcNow;
                    SaveLicenseCache();
                    LogLicenseMessage("LunaLink License: License key successfully validated. Unlimited features active.");
                    return true;
                }
                else
                {
                    string message = root.TryGetProperty("message", out var msgProp) ? msgProp.GetString() ?? "Invalid key" : "Invalid key";
                    _isLicenseValid = false;
                    _lastSuccessfulValidationTime = null;
                    ClearLicenseCache();
                    LogLicenseMessage($"LunaLink License: Key validation failed: {message}. Running in Freemium mode.", isWarning: true);
                    return true;
                }
            }
            else
            {
                LogLicenseMessage($"LunaLink License: Validation server returned status {response.StatusCode}.", isWarning: true);
            }
        }
        catch (Exception ex)
        {
            LogLicenseMessage($"LunaLink License: Error contacting validation server at https://lunasoft.az. Exception: {ex.Message}", isWarning: true);
        }

        _isLicenseValid = false;
        LogLicenseMessage("LunaLink License: Server unreachable. Running in Freemium mode.", isWarning: true);
        return false;
    }

    private void LogLicenseMessage(string message, bool isWarning = false)
    {
        if (isWarning)
            _logger.LogWarning(message);
        else
            _logger.LogInformation(message);

        System.Diagnostics.Trace.WriteLine(message);
        Console.WriteLine(message);
    }

    private bool LoadLicenseCache()
    {
        try
        {
            var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ?? 
                          Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
            var cachePath = Path.Combine(dataDir, "license.cache");

            if (!File.Exists(cachePath))
                return false;

            var bytes = File.ReadAllBytes(cachePath);
            var machineId = GetMachineId();
            var key = DeriveKey(machineId);
            var decryptedJson = Decrypt(bytes, key);

            using var doc = System.Text.Json.JsonDocument.Parse(decryptedJson);
            var root = doc.RootElement;

            if (root.TryGetProperty("licenseKey", out var licenseKeyProp) &&
                root.TryGetProperty("lastValidationTime", out var timeProp) &&
                root.TryGetProperty("machineId", out var machineIdProp))
            {
                var cachedKey = licenseKeyProp.GetString();
                var cachedTimeStr = timeProp.GetString();
                var cachedMachineId = machineIdProp.GetString();

                if (cachedKey == _options.LicenseKey && 
                    cachedMachineId == machineId && 
                    DateTimeOffset.TryParse(cachedTimeStr, out var parsedTime))
                {
                    _lastSuccessfulValidationTime = parsedTime;
                    _isLicenseValid = true;
                    LogLicenseMessage("LunaLink License: Loaded cached license validation from disk. Server connection not required.");
                    return true;
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("LunaLink License: Failed to load or decrypt license cache: {Message}", ex.Message);
        }
        return false;
    }

    private void SaveLicenseCache()
    {
        if (string.IsNullOrWhiteSpace(_options.LicenseKey) || !_lastSuccessfulValidationTime.HasValue)
            return;

        try
        {
            var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ?? 
                          Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
            
            Directory.CreateDirectory(dataDir);
            var cachePath = Path.Combine(dataDir, "license.cache");

            var machineId = GetMachineId();
            var payload = new Dictionary<string, string>
            {
                { "licenseKey", _options.LicenseKey },
                { "lastValidationTime", _lastSuccessfulValidationTime.Value.ToString("o") },
                { "machineId", machineId }
            };

            var json = System.Text.Json.JsonSerializer.Serialize(payload);
            var key = DeriveKey(machineId);
            var encryptedBytes = Encrypt(json, key);

            File.WriteAllBytes(cachePath, encryptedBytes);
            _logger.LogDebug("LunaLink License: License cache saved successfully.");
        }
        catch (Exception ex)
        {
            _logger.LogWarning("LunaLink License: Failed to save license cache: {Message}", ex.Message);
        }
    }

    private void ClearLicenseCache()
    {
        try
        {
            var dataDir = Environment.GetEnvironmentVariable("SCADA_DATA_DIR") ?? 
                          Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "LunaLink");
            var cachePath = Path.Combine(dataDir, "license.cache");

            if (File.Exists(cachePath))
            {
                File.Delete(cachePath);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("LunaLink License: Failed to clear license cache: {Message}", ex.Message);
        }
    }

    private static byte[] DeriveKey(string machineId)
    {
        var salt = "LunaLinkLicenseSecureSalt_987654321";
        var bytes = Encoding.UTF8.GetBytes(machineId + salt);
        return SHA256.HashData(bytes);
    }

    private static byte[] Encrypt(string plainText, byte[] key)
    {
        using var aes = Aes.Create();
        aes.Key = key;
        aes.GenerateIV();
        var iv = aes.IV;
        
        using var encryptor = aes.CreateEncryptor(aes.Key, aes.IV);
        using var ms = new MemoryStream();
        
        ms.WriteByte((byte)iv.Length);
        ms.Write(iv, 0, iv.Length);
        
        using (var cs = new CryptoStream(ms, encryptor, CryptoStreamMode.Write))
        using (var sw = new StreamWriter(cs, Encoding.UTF8))
        {
            sw.Write(plainText);
        }
        return ms.ToArray();
    }

    private static string Decrypt(byte[] cipherText, byte[] key)
    {
        using var aes = Aes.Create();
        aes.Key = key;
        
        if (cipherText.Length < 1)
            throw new InvalidDataException("Invalid encrypted payload");
            
        int ivLength = cipherText[0];
        if (cipherText.Length < 1 + ivLength)
            throw new InvalidDataException("Invalid encrypted payload structure");
            
        var iv = new byte[ivLength];
        Array.Copy(cipherText, 1, iv, 0, ivLength);
        aes.IV = iv;

        using var decryptor = aes.CreateDecryptor(aes.Key, aes.IV);
        using var ms = new MemoryStream(cipherText, 1 + ivLength, cipherText.Length - 1 - ivLength);
        using var cs = new CryptoStream(ms, decryptor, CryptoStreamMode.Read);
        using var sr = new StreamReader(cs, Encoding.UTF8);
        return sr.ReadToEnd();
    }
}
