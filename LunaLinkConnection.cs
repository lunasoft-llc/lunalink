using System;
using System.IO;
using System.Net.Sockets;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using System.Collections.Generic;
using MessagePack;
using Microsoft.Extensions.Logging;

namespace LunaLink;

/// <summary>
/// Manages a single LunaLink TCP connection (reader loop + writer queue).
/// Thread-safe: one reader task, one writer task, channel-based send queue.
/// </summary>
public sealed class LunaLinkConnection : IAsyncDisposable
{
    private readonly Stream _stream;
    private readonly ILogger _logger;
    private readonly Channel<(LunaLinkFrame frame, TaskCompletionSource? ack)> _sendQueue;
    private readonly ConcurrentDictionary<uint, TaskCompletionSource> _pendingAcks = new();
    private uint _sequenceNumber;
    private readonly CancellationTokenSource _cts = new();
    private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _disconnected;
    private long _lastReceivedTicks = DateTime.UtcNow.Ticks;
    private int _closeReason = -1;

    public string RemoteEndpoint { get; }
    public string? NodeId { get; set; }
    public bool IsAlive => Volatile.Read(ref _disconnected) == 0;

    /// <summary>Completes once the connection has been closed for any reason.</summary>
    public Task Completion => _closed.Task;

    /// <summary>What the remote side can receive. Every outgoing frame is checked against it.</summary>
    public LunaLinkPeerCapabilities PeerCapabilities { get; set; } = LunaLinkPeerCapabilities.Default;

    /// <summary>Received compressed payloads use the portable <c>lz4-block</c> container.</summary>
    public bool ReceiveLz4Block { get; set; }

    /// <summary>Received frames are not CRC-checked (<c>no-crc</c> negotiated on TLS).</summary>
    public bool ReceiveNoCrc { get; set; }

    /// <summary>Largest payload this side accepts; larger frames close the connection.</summary>
    public int MaxReceivePayloadBytes { get; set; } = LunaLinkFrame.MaxPayloadSize;

    /// <summary>Largest size a compressed payload may expand to; checked before allocating.</summary>
    public int MaxDecodedBytes { get; set; } = LunaLinkFrame.MaxPayloadSize;

    /// <summary>
    /// Refuse frames with the <c>Compressed</c> flag. The master sets this until <c>Hello</c> succeeds:
    /// nothing a peer may send before that is ever compressed (spec section 4.2.1).
    /// </summary>
    public bool RejectCompressed { get; set; }

    /// <summary>True if the stream is protected by TLS.</summary>
    public bool IsTls { get; init; }

    /// <summary>The certificate the peer presented during the TLS handshake, if any.</summary>
    public X509Certificate2? RemoteCertificate { get; init; }

    /// <summary>Time the last frame was received from the peer.</summary>
    public DateTimeOffset LastReceivedAt => new(Interlocked.Read(ref _lastReceivedTicks), TimeSpan.Zero);

    /// <summary>Why the connection was closed, if a side chose to close it. Null while open or when the peer vanished.</summary>
    public LunaLinkDisconnectReason? CloseReason
    {
        get { var v = Volatile.Read(ref _closeReason); return v < 0 ? null : (LunaLinkDisconnectReason)v; }
    }

    /// <summary>Test-only fault injection.</summary>
    internal ILunaLinkFaultInjector? FaultInjector { get; init; }

    public event Func<LunaLinkFrame, Task>? FrameReceived;
    public event Action? Disconnected;

    public LunaLinkConnection(Stream stream, string remoteEndpoint, ILogger logger)
    {
        _stream = stream;
        _logger = logger;
        RemoteEndpoint = remoteEndpoint;
        _sendQueue = Channel.CreateBounded<(LunaLinkFrame, TaskCompletionSource?)>(
            new BoundedChannelOptions(SendQueueCapacity) { FullMode = BoundedChannelFullMode.Wait });
    }

    private Task? _writerTask;

    public void Start()
    {
        _ = Task.Run(() => ReaderLoop(_cts.Token));
        _writerTask = Task.Run(() => WriterLoop(_cts.Token));
    }

    /// <summary>Records why this side is closing; the first reason wins.</summary>
    public void SetCloseReason(LunaLinkDisconnectReason reason) =>
        Interlocked.CompareExchange(ref _closeReason, (int)reason, -1);

    /// <summary>
    /// Stops accepting new frames, gives already queued frames up to <paramref name="drainTimeout"/>
    /// to reach the wire, then closes the connection. Used to deliver a final message such as a rejection.
    /// </summary>
    public async Task CloseAsync(TimeSpan drainTimeout)
    {
        _sendQueue.Writer.TryComplete();
        if (_writerTask != null)
        {
            try { await _writerTask.WaitAsync(drainTimeout); }
            catch (TimeoutException) { }
        }
        MarkDisconnected();
    }

    /// <summary>Sends <c>Error</c> (spec section 7.12) and closes the connection.</summary>
    public async Task SendErrorAndCloseAsync(LunaLinkErrorCode code, string message,
        LunaLinkDisconnectReason reason = LunaLinkDisconnectReason.ProtocolError)
    {
        SetCloseReason(reason);
        try
        {
            if (IsAlive)
            {
                var text = message.Length <= 200 ? message : message[..200];
                // Never compressed: the peer may not have negotiated anything yet.
                var (payload, _) = LunaLinkSerializer.Serialize(new ErrorMessage { Code = (int)code, Message = text },
                    new LunaLinkPeerCapabilities(false, LunaLinkCapabilities.MinMaxPayloadBytes));
                _sendQueue.Writer.TryWrite((BuildFrame(LunaLinkMessageType.Error, payload), null));
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "LunaLink [{Remote}]: Could not queue Error frame.", RemoteEndpoint);
        }
        await CloseAsync(TimeSpan.FromSeconds(1));
    }

    // Called by the reader loop only (no concurrent read): queue Error, let the writer flush it,
    // half-close and discard unread input so the peer receives the Error instead of a reset.
    private async Task CloseFromReaderAsync(LunaLinkErrorCode code, string message)
    {
        SetCloseReason(LunaLinkDisconnectReason.ProtocolError);
        try
        {
            var (payload, _) = LunaLinkSerializer.Serialize(new ErrorMessage { Code = (int)code, Message = message.Length <= 200 ? message : message[..200] },
                new LunaLinkPeerCapabilities(false, LunaLinkCapabilities.MinMaxPayloadBytes));
            _sendQueue.Writer.TryWrite((BuildFrame(LunaLinkMessageType.Error, payload), null));
            _sendQueue.Writer.TryComplete();
            if (_writerTask != null)
            {
                try { await _writerTask.WaitAsync(TimeSpan.FromSeconds(1)); } catch (TimeoutException) { }
            }
            if (_stream is System.Net.Sockets.NetworkStream ns)
            {
                ns.Socket.Shutdown(System.Net.Sockets.SocketShutdown.Send);
                var sink = new byte[4096];
                var until = DateTime.UtcNow.AddMilliseconds(500);
                while (DateTime.UtcNow < until)
                {
                    using var cts = new CancellationTokenSource(until - DateTime.UtcNow);
                    int n;
                    try { n = await ns.ReadAsync(sink, cts.Token); } catch { break; }
                    if (n == 0) break;
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "LunaLink [{Remote}]: Error frame could not be delivered.", RemoteEndpoint);
        }
        MarkDisconnected();
    }

    // Send a frame; if RequiresAck, awaits acknowledgment (max 3s)
    /// <summary>
    /// Queues a frame only if the send queue has room, for data that may be dropped (forwarded values):
    /// a peer that stops reading must not make the master buffer without limit.
    /// </summary>
    public bool TrySend(LunaLinkFrame frame)
    {
        if (!IsAlive || frame.RequiresAck) return false;
        var peer = PeerCapabilities;
        if (frame.Payload.Length > peer.MaxPayloadBytes || (frame.IsCompressed && !peer.AllowCompression)) return false;
        if (_sendQueue.Reader.Count >= SendQueueCapacity / 2) return false; // keep room for acks and control frames
        return _sendQueue.Writer.TryWrite((frame, null));
    }

    private const int SendQueueCapacity = 512;

    /// <summary>A write that does not complete within this time closes the connection (slow or stalled reader).</summary>
    public TimeSpan WriteTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public async Task SendAsync(LunaLinkFrame frame, CancellationToken ct = default)
    {
        if (!IsAlive) throw new InvalidOperationException("Connection is closed.");
        var peer = PeerCapabilities;
        if (frame.Payload.Length > peer.MaxPayloadBytes)
            throw new LunaLinkPayloadTooLargeException(frame.Payload.Length, peer.MaxPayloadBytes);
        if (frame.IsCompressed && !peer.AllowCompression)
            throw new InvalidOperationException("LunaLink: peer did not accept compressed frames.");

        TaskCompletionSource? tcs = null;
        if (frame.RequiresAck)
        {
            tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingAcks[frame.SequenceNumber] = tcs;
            // The connection may have closed between the IsAlive check and registration.
            if (!IsAlive) FailPendingAcks();
        }

        await _sendQueue.Writer.WriteAsync((frame, tcs), ct);

        if (tcs != null)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeout.Token);
            try { await tcs.Task.WaitAsync(linked.Token); }
            catch (OperationCanceledException)
            {
                _pendingAcks.TryRemove(frame.SequenceNumber, out _);
                throw new TimeoutException($"LunaLink: ACK timeout for seq={frame.SequenceNumber}");
            }
        }
    }

    /// <summary>Serializes <paramref name="message"/> according to the peer's capabilities and wraps it in a frame.</summary>
    public LunaLinkFrame BuildMessageFrame<T>(LunaLinkMessageType type, T message)
    {
        var (payload, flags) = LunaLinkSerializer.Serialize(message, PeerCapabilities);
        return BuildFrame(type, payload, flags);
    }

    /// <summary>Decodes a received frame with the container negotiated for this connection.</summary>
    public T Decode<T>(LunaLinkFrame frame) =>
        LunaLinkSerializer.Deserialize<T>(frame.Payload, frame.Flags, ReceiveLz4Block, MaxDecodedBytes);

    public LunaLinkFrame BuildFrame(LunaLinkMessageType type, byte[] payload,
        LunaLinkFlags flags = LunaLinkFlags.None)
    {
        var seq = Interlocked.Increment(ref _sequenceNumber);
        return new LunaLinkFrame
        {
            MagicBytes = LunaLinkFrame.Magic,
            Version = LunaLinkFrame.ProtocolVersion,
            MessageType = type,
            Flags = flags,
            SequenceNumber = (uint)seq,
            Payload = payload
        };
    }

    private async Task ReaderLoop(CancellationToken ct)
    {
        var headerBuf = new byte[LunaLinkFrame.HeaderSize];
        try
        {
            while (!ct.IsCancellationRequested)
            {
                // Read fixed header
                await ReadExactAsync(_stream, headerBuf, ct);

                if (!LunaLinkFrame.TryReadHeader(headerBuf, out var magic, out var ver,
                        out var msgType, out var flags, out var seq, out var payloadLen))
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Invalid frame header. Disconnecting.", RemoteEndpoint);
                    await CloseFromReaderAsync(LunaLinkErrorCode.BadMagic, "Frame does not start with the LLNK magic.");
                    break;
                }

                if (payloadLen > MaxReceivePayloadBytes)
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Payload too large ({Len} bytes). Disconnecting.", RemoteEndpoint, payloadLen);
                    await CloseFromReaderAsync(LunaLinkErrorCode.FrameTooLarge,
                        $"Payload of {payloadLen} bytes exceeds the limit of {MaxReceivePayloadBytes} bytes.");
                    break;
                }

                // Read payload + CRC straight behind the header, so the CRC is checked without another copy.
                var fullFrame = new byte[LunaLinkFrame.HeaderSize + payloadLen + 2];
                Array.Copy(headerBuf, fullFrame, LunaLinkFrame.HeaderSize);
                await ReadExactAsync(_stream, fullFrame.AsMemory(LunaLinkFrame.HeaderSize), ct);
                Interlocked.Exchange(ref _lastReceivedTicks, DateTime.UtcNow.Ticks);

                if (!ReceiveNoCrc && !LunaLinkFrame.ValidateCrc(fullFrame, (int)payloadLen))
                {
                    _logger.LogWarning("LunaLink [{Remote}]: CRC mismatch. Skipping frame.", RemoteEndpoint);
                    continue;
                }

                if (RejectCompressed && (flags & LunaLinkFlags.Compressed) != 0)
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Compressed frame before the session was established. Disconnecting.", RemoteEndpoint);
                    await CloseFromReaderAsync(LunaLinkErrorCode.DecodeFailed, "Compressed frames are not allowed before Hello.");
                    break;
                }

                // Unsupported version: a Hello goes up so the master can answer with SupportedVersions;
                // anything else ends the connection (spec section 13).
                if (Array.IndexOf(LunaLinkFrame.SupportedVersions, ver) < 0 && msgType != LunaLinkMessageType.Hello)
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Unsupported frame version {Version}. Disconnecting.", RemoteEndpoint, ver);
                    await CloseFromReaderAsync(LunaLinkErrorCode.UnsupportedVersion, $"Frame version {ver} is not supported.");
                    break;
                }

                var payload = fullFrame[LunaLinkFrame.HeaderSize..(LunaLinkFrame.HeaderSize + (int)payloadLen)];
                var frame = LunaLinkFrame.FromBuffer(headerBuf, payload);

                // Handle ACK internally
                if (msgType == LunaLinkMessageType.Ack)
                {
                    // An Ack is tiny and never compressed; anything else is ignored rather than decoded.
                    if ((flags & LunaLinkFlags.Compressed) != 0) continue;
                    AckMessage ack;
                    try { ack = Decode<AckMessage>(frame); }
                    catch (Exception ex) when (ex is MessagePackSerializationException or InvalidDataException)
                    {
                        _logger.LogWarning("LunaLink [{Remote}]: Undecodable Ack ignored.", RemoteEndpoint);
                        continue;
                    }
                    if (_pendingAcks.TryRemove(ack.AckedSeq, out var tcs))
                        tcs.TrySetResult();
                    continue;
                }

                // Send ACK if required
                if ((flags & LunaLinkFlags.RequiresAck) != 0)
                {
                    var (ackPayload, _) = LunaLinkSerializer.Serialize(new AckMessage { AckedSeq = seq });
                    var ackFrame = BuildFrame(LunaLinkMessageType.Ack, ackPayload);
                    await _sendQueue.Writer.WriteAsync((ackFrame, null), ct);
                }

                if (FaultInjector != null)
                    await FaultInjector.BeforeDispatchAsync(this, frame, ct);

                if (FrameReceived != null)
                    await FrameReceived.Invoke(frame);
            }
        }
        catch (OperationCanceledException) { }
        catch (EndOfStreamException) when (IsAlive)
        {
            _logger.LogInformation("LunaLink [{Remote}]: Connection closed by remote.", RemoteEndpoint);
        }
        catch (Exception ex) when (IsAlive)
        {
            _logger.LogError(ex, "LunaLink [{Remote}]: Reader error.", RemoteEndpoint);
        }
        finally
        {
            // A reader that stops while frames are still queued (e.g. an Error being sent)
            // lets the writer drain briefly before the socket is closed.
            if (_sendQueue.Reader.Count > 0 && IsAlive)
            {
                _sendQueue.Writer.TryComplete();
                if (_writerTask != null)
                {
                    try { await _writerTask.WaitAsync(TimeSpan.FromSeconds(1)); } catch { }
                }
            }
            MarkDisconnected();
        }
    }

    private async Task WriterLoop(CancellationToken ct)
    {
        try
        {
            await foreach (var (frame, _) in _sendQueue.Reader.ReadAllAsync(ct))
            {
                if (FaultInjector != null && !await FaultInjector.BeforeSendAsync(this, frame, ct))
                {
                    MarkDisconnected();
                    break;
                }
                var buf = new byte[frame.TotalSize];
                // Hello and HelloAck always carry a CRC (spec section 3.3).
                var writeCrc = !PeerCapabilities.NoCrc ||
                               frame.MessageType is LunaLinkMessageType.Hello or LunaLinkMessageType.HelloAck;
                frame.WriteTo(buf, writeCrc);
                using (var writeTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    writeTimeout.CancelAfter(WriteTimeout);
                    try { await _stream.WriteAsync(buf, writeTimeout.Token); }
                    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                    {
                        _logger.LogWarning("LunaLink [{Remote}]: Peer did not read for {Seconds:F0}s. Disconnecting.", RemoteEndpoint, WriteTimeout.TotalSeconds);
                        SetCloseReason(LunaLinkDisconnectReason.HeartbeatTimeout);
                        MarkDisconnected();
                        break;
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) when (IsAlive)
        {
            _logger.LogError(ex, "LunaLink [{Remote}]: Writer error.", RemoteEndpoint);
            MarkDisconnected();
        }
    }

    private void MarkDisconnected()
    {
        if (Interlocked.Exchange(ref _disconnected, 1) != 0) return;
        try { _cts.Cancel(); } catch (ObjectDisposedException) { }
        try { _stream.Close(); } catch { }
        FailPendingAcks();
        try { Disconnected?.Invoke(); }
        finally { _closed.TrySetResult(); }
    }

    // Senders waiting for an ACK fail immediately instead of sitting out the full ACK timeout.
    private void FailPendingAcks()
    {
        foreach (var seq in _pendingAcks.Keys)
            if (_pendingAcks.TryRemove(seq, out var tcs))
                tcs.TrySetException(new IOException($"LunaLink [{RemoteEndpoint}]: Connection closed before ACK was received."));
    }

    private static Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct) =>
        ReadExactAsync(stream, buffer.AsMemory(), ct);

    private static async Task ReadExactAsync(Stream stream, Memory<byte> buffer, CancellationToken ct)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int n = await stream.ReadAsync(buffer[read..], ct);
            if (n == 0) throw new EndOfStreamException("Connection closed by remote.");
            read += n;
        }
    }

    public async ValueTask DisposeAsync()
    {
        MarkDisconnected();
        _sendQueue.Writer.TryComplete();
        await _stream.DisposeAsync();
        _cts.Dispose();
    }
}

/// <summary>Test-only hook to inject faults into a connection (replaces the 1.x <c>IsChaosMode</c> option).</summary>
internal interface ILunaLinkFaultInjector
{
    /// <summary>Called before a frame is written. Return false to drop the connection instead.</summary>
    ValueTask<bool> BeforeSendAsync(LunaLinkConnection connection, LunaLinkFrame frame, CancellationToken ct) => ValueTask.FromResult(true);

    /// <summary>Called before a received frame is dispatched; may delay it.</summary>
    ValueTask BeforeDispatchAsync(LunaLinkConnection connection, LunaLinkFrame frame, CancellationToken ct) => ValueTask.CompletedTask;

    /// <summary>Called before the node outbox writes a batch; may throw to simulate a full disk.</summary>
    void BeforeOutboxWrite() { }
}
