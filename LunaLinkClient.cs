using System;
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

    private DateTime _lastCpuTime = DateTime.MinValue;
    private TimeSpan _lastProcessorTime;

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

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("LunaLink Client started. Target: {Host}:{Port}", _options.MasterHost, _options.Port);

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
        var tcp = new TcpClient();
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

        _connection = new LunaLinkConnection(stream, _options.MasterHost!, _logger);
        _connection.FrameReceived += frame => OnFrameReceived(frame, ct);
        _connection.Disconnected += () =>
        {
            _registered = false;
            _logger.LogWarning("LunaLink Client: Disconnected from master.");
        };
        _connection.Start();

        // Register with master
        await SendHelloAsync(ct);

        // Start loops
        _ = Task.Run(() => HeartbeatLoop(ct), ct);
        _ = Task.Run(() => ChaosLoop(ct), ct);

        // Replay outbox
        await ReplayOutboxAsync(ct);

        // Wait until disconnected
        while (_connection.IsAlive && !ct.IsCancellationRequested)
            await Task.Delay(500, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private async Task SendHelloAsync(CancellationToken ct)
    {
        var (payload, flags) = LunaLinkSerializer.Serialize(new HelloMessage
        {
            NodeId = _options.NodeId,
            NodeName = _options.NodeName,
            Version = typeof(LunaLinkClient).Assembly.GetName().Version?.ToString() ?? "1.0.0",
            Capabilities = ["tag-delta", "heartbeat", "snapshot", "write"],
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

                var (payload, flags) = LunaLinkSerializer.Serialize(new HeartbeatMessage
                {
                    TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    ConnectedDeviceCount = deviceCount,
                    CpuPercent = GetCpuPercent(),
                    AvailableMemoryBytes = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes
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

    public async Task SendTagDeltaAsync(IEnumerable<(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)> deltas, CancellationToken ct = default)
    {
        var deltaItems = deltas.Select(d => new TagDeltaItem
        {
            TagId = LunaLinkSerializer.GuidToBytes(d.tagId),
            ValueBytes = LunaLinkValueEncoder.Encode(d.value, d.dataType),
            Quality = (byte)d.quality,
            TimestampMs = d.timestamp.ToUnixTimeMilliseconds(),
            DataType = (byte)d.dataType
        }).ToArray();

        bool sent = false;
        if (_connection?.IsAlive == true && _registered)
        {
            try
            {
                var (payload, flags) = LunaLinkSerializer.Serialize(new TagDeltaMessage
                {
                    Deltas = deltaItems,
                    BatchTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                });
                var frame = _connection.BuildFrame(LunaLinkMessageType.TagDelta, payload, flags);
                await _connection.SendAsync(frame, ct);
                sent = true;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "LunaLink Client: Failed to send live tag delta. Buffering to outbox.");
            }
        }

        if (!sent)
        {
            // Buffer to outbox for later replay
            await _outbox.EnqueueAsync(deltaItems, ct);
        }
    }

    private async Task ReplayOutboxAsync(CancellationToken ct)
    {
        if (!_registered) return;

        _logger.LogInformation("LunaLink Client: Starting outbox replay...");

        while (!ct.IsCancellationRequested && _connection?.IsAlive == true && _registered)
        {
            var batches = await _outbox.GetPendingBatchesAsync(50, ct);
            if (batches.Count == 0) break;

            _logger.LogInformation("LunaLink Client: Replaying {Count} outbox batches...", batches.Count);

            foreach (var batch in batches)
            {
                if (!_connection.IsAlive || !_registered) break;

                try
                {
                    var (payload, flags) = LunaLinkSerializer.Serialize(new TagDeltaMessage
                    {
                        Deltas = batch.Deltas,
                        BatchTimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                    });

                    // Set RequiresAck flag to ensure it is acknowledged before deleting
                    var frame = _connection.BuildFrame(
                        LunaLinkMessageType.TagDelta, 
                        payload, 
                        flags | LunaLinkFlags.RequiresAck);

                    await _connection.SendAsync(frame, ct);

                    await _outbox.DeleteBatchAsync(batch.Id, ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "LunaLink Client: Failed to replay outbox batch {Id}. Retrying later.", batch.Id);
                    return;
                }
            }
        }

        _logger.LogInformation("LunaLink Client: Outbox replay process finished.");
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

            case LunaLinkMessageType.SnapshotResp:
                var snap = LunaLinkSerializer.Deserialize<SnapshotRespMessage>(frame.Payload, frame.Flags);
                foreach (var tag in snap.Tags)
                {
                    var tagId = LunaLinkSerializer.BytesToGuid(tag.TagId);
                    var value = LunaLinkValueEncoder.Decode(tag.ValueBytes, (LunaLinkDataType)tag.DataType);
                    await _callback.ProcessDataPointAsync(tagId, value, (LunaLinkQuality)tag.Quality,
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

    private async Task HandleWriteCommand(TagWriteCmdMessage cmd, CancellationToken ct)
    {
        var tagId = LunaLinkSerializer.BytesToGuid(cmd.TagId);
        var value = LunaLinkValueEncoder.Decode(cmd.ValueBytes, (LunaLinkDataType)cmd.DataType);

        _logger.LogInformation("LunaLink Client: Routing write command for tag {TagId}...", tagId);

        bool success = await _callback.WriteTagAsync(tagId, value, ct);
        string? error = success ? null : "Write failed at connector or tag not found.";

        // Respond with ACK
        if (_connection?.IsAlive == true)
        {
            var (payload, flags) = LunaLinkSerializer.Serialize(new TagWriteAckMessage
            {
                SeqRef = cmd.SeqRef,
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
}
