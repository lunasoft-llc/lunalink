using System;
using System.IO;
using System.Net.Sockets;
using System.Net.Security;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using System.Collections.Generic;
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

    public string RemoteEndpoint { get; }
    public string? NodeId { get; set; }
    public bool IsAlive => Volatile.Read(ref _disconnected) == 0;

    /// <summary>Completes once the connection has been closed for any reason.</summary>
    public Task Completion => _closed.Task;

    /// <summary>What the remote side can receive. Every outgoing frame is checked against it.</summary>
    public LunaLinkPeerCapabilities PeerCapabilities { get; set; } = LunaLinkPeerCapabilities.Default;

    /// <summary>Largest payload this side accepts; larger frames close the connection.</summary>
    public int MaxReceivePayloadBytes { get; init; } = LunaLinkFrame.MaxPayloadSize;

    public event Func<LunaLinkFrame, Task>? FrameReceived;
    public event Action? Disconnected;

    public LunaLinkConnection(Stream stream, string remoteEndpoint, ILogger logger)
    {
        _stream = stream;
        _logger = logger;
        RemoteEndpoint = remoteEndpoint;
        _sendQueue = Channel.CreateBounded<(LunaLinkFrame, TaskCompletionSource?)>(
            new BoundedChannelOptions(512) { FullMode = BoundedChannelFullMode.Wait });
    }

    private Task? _writerTask;

    public void Start()
    {
        _ = Task.Run(() => ReaderLoop(_cts.Token));
        _writerTask = Task.Run(() => WriterLoop(_cts.Token));
    }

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

    // Send a frame; if RequiresAck, awaits acknowledgment (max 3s)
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
                    break;
                }

                if (payloadLen > MaxReceivePayloadBytes)
                {
                    _logger.LogWarning("LunaLink [{Remote}]: Payload too large ({Len} bytes). Disconnecting.", RemoteEndpoint, payloadLen);
                    break;
                }

                // Read payload + CRC
                var payloadAndCrc = new byte[payloadLen + 2];
                await ReadExactAsync(_stream, payloadAndCrc, ct);

                // Validate CRC over header[0..14] + payload
                var fullFrame = new byte[15 + payloadLen + 2];
                Array.Copy(headerBuf, fullFrame, 15);
                Array.Copy(payloadAndCrc, 0, fullFrame, 15, payloadLen + 2);

                if (!LunaLinkFrame.ValidateCrc(fullFrame, (int)payloadLen))
                {
                    _logger.LogWarning("LunaLink [{Remote}]: CRC mismatch. Skipping frame.", RemoteEndpoint);
                    continue;
                }

                var payload = payloadAndCrc[..(int)payloadLen];
                var frame = LunaLinkFrame.FromBuffer(headerBuf, payload);

                // Handle ACK internally
                if (msgType == LunaLinkMessageType.Ack)
                {
                    var ack = LunaLinkSerializer.Deserialize<AckMessage>(payload, flags);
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
            MarkDisconnected();
        }
    }

    private async Task WriterLoop(CancellationToken ct)
    {
        try
        {
            await foreach (var (frame, _) in _sendQueue.Reader.ReadAllAsync(ct))
            {
                var buf = new byte[frame.TotalSize];
                frame.WriteTo(buf);
                await _stream.WriteAsync(buf, ct);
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

    private static async Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        int read = 0;
        while (read < buffer.Length)
        {
            int n = await stream.ReadAsync(buffer.AsMemory(read), ct);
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
