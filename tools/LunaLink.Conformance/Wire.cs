using System.Buffers.Binary;
using System.Net.Sockets;

namespace LunaLink.Conformance;

/// <summary>Raw LunaLink frame I/O over one TCP connection, independent of the library's connection class.</summary>
internal sealed class Wire : IAsyncDisposable
{
    private readonly TcpClient _tcp;
    private readonly NetworkStream _stream;
    private uint _seq;

    public bool Lz4Block { get; set; }
    public bool AllowCompression { get; set; } = true;

    public Wire(TcpClient tcp)
    {
        _tcp = tcp;
        _tcp.NoDelay = true;
        _stream = tcp.GetStream();
    }

    public static async Task<Wire> ConnectAsync(string host, int port, CancellationToken ct)
    {
        var tcp = new TcpClient();
        await tcp.ConnectAsync(host, port, ct);
        return new Wire(tcp);
    }

    public static byte[] Encode(LunaLinkMessageType type, byte[] payload, LunaLinkFlags flags, uint seq, byte version = 1, bool corruptCrc = false)
    {
        var frame = new LunaLinkFrame
        {
            MagicBytes = LunaLinkFrame.Magic, Version = version, MessageType = type, Flags = flags, SequenceNumber = seq, Payload = payload
        };
        var buffer = new byte[frame.TotalSize];
        frame.WriteTo(buffer);
        if (corruptCrc) buffer[^1] ^= 0xFF;
        return buffer;
    }

    public Task SendRawAsync(byte[] bytes, CancellationToken ct) => _stream.WriteAsync(bytes, ct).AsTask();

    public async Task SendAsync<T>(LunaLinkMessageType type, T message, CancellationToken ct, bool neverCompress = false)
    {
        var peer = new LunaLinkPeerCapabilities(AllowCompression && !neverCompress, LunaLinkFrame.MaxPayloadSize) { Lz4Block = Lz4Block };
        var (payload, flags) = LunaLinkSerializer.Serialize(message, peer);
        await SendRawAsync(Encode(type, payload, flags, ++_seq), ct);
    }

    public async Task SendCompressedAsync<T>(LunaLinkMessageType type, T message, CancellationToken ct)
    {
        var raw = MessagePack.MessagePackSerializer.Serialize(message);
        var payload = Lz4Block ? LunaLinkSerializer.EncodeLz4Block(raw) : K4os.Compression.LZ4.LZ4Pickler.Pickle(raw);
        await SendRawAsync(Encode(type, payload, LunaLinkFlags.Compressed, ++_seq), ct);
    }

    /// <summary>Reads the next frame. Returns null on timeout or when the peer closed the connection.</summary>
    public async Task<LunaLinkFrame?> ReceiveAsync(TimeSpan timeout, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            var header = new byte[LunaLinkFrame.HeaderSize];
            if (!await ReadExactAsync(header, cts.Token)) return null;
            if (!LunaLinkFrame.TryReadHeader(header, out _, out _, out _, out _, out _, out var len))
                throw new InvalidDataException("bad magic from peer");
            if (len > LunaLinkFrame.MaxPayloadSize) throw new InvalidDataException("oversized frame from peer");
            var rest = new byte[len + 2];
            if (!await ReadExactAsync(rest, cts.Token)) return null;
            var full = new byte[header.Length + rest.Length];
            header.CopyTo(full, 0);
            rest.CopyTo(full, header.Length);
            var crc = BinaryPrimitives.ReadUInt16BigEndian(rest.AsSpan((int)len));
            if (crc != 0 && !LunaLinkFrame.ValidateCrc(full, (int)len))
                throw new InvalidDataException($"CRC mismatch on a {(LunaLinkMessageType)header[5]} frame from peer");
            return LunaLinkFrame.FromBuffer(header, rest[..(int)len]);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested) { return null; }
        catch (IOException) { return null; }
    }

    /// <summary>Waits for a frame of the given type, answering Ping and Heartbeat on the way.</summary>
    public async Task<LunaLinkFrame?> ExpectAsync(LunaLinkMessageType type, TimeSpan timeout, CancellationToken ct, bool asMaster = false)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var frame = await ReceiveAsync(deadline - DateTime.UtcNow, ct);
            if (frame is null) return null;
            if (frame.Value.MessageType == type) return frame;
            if (asMaster) await AnswerAsMasterAsync(frame.Value, ct);
        }
        return null;
    }

    public async Task AnswerAsMasterAsync(LunaLinkFrame frame, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        switch (frame.MessageType)
        {
            case LunaLinkMessageType.Ping:
                var ping = Decode<PingMessage>(frame);
                await SendAsync(LunaLinkMessageType.Pong, new PongMessage { EchoTimestampMs = ping.TimestampMs, ServerTimestampMs = now }, ct);
                break;
            case LunaLinkMessageType.Heartbeat:
                await SendAsync(LunaLinkMessageType.HeartbeatAck, new HeartbeatAckMessage { ServerTimeMs = now }, ct);
                break;
            case LunaLinkMessageType.SnapshotReq:
                await SendAsync(LunaLinkMessageType.SnapshotResp, new SnapshotRespMessage { ServerTimeMs = now }, ct);
                break;
        }
    }

    public T Decode<T>(LunaLinkFrame frame) => LunaLinkSerializer.Deserialize<T>(frame.Payload, frame.Flags, Lz4Block);

    /// <summary>True if the peer closes the connection within the timeout (frames received meanwhile are ignored).</summary>
    public async Task<bool> WaitClosedAsync(TimeSpan timeout, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + timeout;
        var buffer = new byte[4096];
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            while (DateTime.UtcNow < deadline)
                if (await _stream.ReadAsync(buffer, cts.Token) == 0) return true;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested) { return false; }
        catch (IOException) { return true; }
        return false;
    }

    private async Task<bool> ReadExactAsync(byte[] buffer, CancellationToken ct)
    {
        var read = 0;
        while (read < buffer.Length)
        {
            var n = await _stream.ReadAsync(buffer.AsMemory(read), ct);
            if (n == 0) return false;
            read += n;
        }
        return true;
    }

    public ValueTask DisposeAsync()
    {
        _tcp.Dispose();
        return ValueTask.CompletedTask;
    }
}
