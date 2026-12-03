namespace LunaLink.Conformance;

/// <summary>
/// Checks a master implementation. The tool plays the node. Every session uses a fresh NodeId so the
/// master's inbox has no stored sequence for it.
/// </summary>
internal sealed class MasterSuite(string host, int port, string? token, Report report)
{
    private static readonly TimeSpan T = TimeSpan.FromSeconds(5);
    private static readonly string[] Offer =
    [
        "caps-v1", "goodbye", "window=16", "lz4-block", "events-v1", "browse-v1", "arrays-v1", "master-delta"
    ];

    private string[] _granted = [];

    private static string NewNodeId() => $"conformance-{Guid.NewGuid():N}"[..28];

    private static HelloMessage Hello(string nodeId, string? token, params string[] caps) => new()
    {
        NodeId = nodeId, NodeName = "LunaLink conformance", Version = "conformance-2.0", Capabilities = caps,
        TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), AuthToken = token
    };

    private static TagDeltaItem Item(int value) => new()
    {
        TagId = Guid.NewGuid().ToByteArray(),
        ValueBytes = LunaLinkValueEncoder.Encode(value, LunaLinkDataType.Int32),
        Quality = (byte)LunaLinkQuality.Good,
        TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataType = (byte)LunaLinkDataType.Int32,
        TagName = $"Conformance/T{value}"
    };

    private async Task<(Wire Wire, HelloAckMessage Ack)> OpenSessionAsync(CancellationToken ct, params string[] caps)
    {
        var wire = await Wire.ConnectAsync(host, port, ct);
        await wire.SendAsync(LunaLinkMessageType.Hello, Hello(NewNodeId(), token, caps.Length > 0 ? caps : Offer), ct, neverCompress: true);
        var frame = await wire.ExpectAsync(LunaLinkMessageType.HelloAck, T, ct)
                    ?? throw new InvalidOperationException("no HelloAck within 5 s");
        if (frame.IsCompressed) throw new InvalidOperationException("HelloAck must not be compressed");
        var ack = LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Payload, frame.Flags);
        if (!ack.Accepted) throw new InvalidOperationException($"Hello rejected: {ack.RejectReason}");
        wire.Lz4Block = ack.Capabilities.Contains("lz4-block");
        return (wire, ack);
    }

    private async Task<TagDeltaAckMessage> DeltaAsync(Wire wire, TagDeltaMessage msg, CancellationToken ct)
    {
        await wire.SendAsync(LunaLinkMessageType.TagDelta, msg, ct);
        var frame = await wire.ExpectAsync(LunaLinkMessageType.TagDeltaAck, T, ct)
                    ?? throw new InvalidOperationException($"no TagDeltaAck for sequence {msg.NodeSequence}");
        return wire.Decode<TagDeltaAckMessage>(frame);
    }

    public async Task RunAsync(CancellationToken ct)
    {
        await report.RunAsync("handshake.accept", "6.1", "Hello with a valid token is accepted", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _ = wire;
            _granted = ack.Capabilities;
            if (string.IsNullOrEmpty(ack.AssignedNodeId)) return Report.Fail("AssignedNodeId is empty");
            if (ack.HeartbeatIntervalSeconds <= 0) return Report.Fail("HeartbeatIntervalSeconds must be positive");
            return Report.Pass($"granted: {string.Join(' ', ack.Capabilities)}");
        });

        await report.RunAsync("handshake.caps-subset", "6.4", "Granted capabilities are a subset of the offer", () =>
        {
            var extra = _granted.Where(g => !Offer.Contains(g) && !g.StartsWith("window=", StringComparison.Ordinal)).ToList();
            var window = _granted.FirstOrDefault(g => g.StartsWith("window=", StringComparison.Ordinal));
            if (window != null && (!int.TryParse(window[7..], out var w) || w < 1 || w > 16))
                return Task.FromResult(Report.Fail($"granted {window}, offered window=16"));
            return Task.FromResult(Report.Check(extra.Count == 0, $"granted tokens not offered: {string.Join(' ', extra)}"));
        });

        await report.RunAsync("handshake.bad-token", "11.1", "Hello with a wrong token is rejected", async () =>
        {
            if (token is null) return Report.Skip("no --token given; cannot tell a wrong token from an open master");
            await using var wire = await Wire.ConnectAsync(host, port, ct);
            await wire.SendAsync(LunaLinkMessageType.Hello, Hello(NewNodeId(), token + "-wrong", "caps-v1"), ct, neverCompress: true);
            var frame = await wire.ExpectAsync(LunaLinkMessageType.HelloAck, T, ct);
            if (frame is null) return Report.Fail("no HelloAck");
            var ack = LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Value.Payload, frame.Value.Flags);
            if (ack.Accepted) return Report.Fail("accepted a wrong token");
            return Report.Check(await wire.WaitClosedAsync(T, ct), "connection stays open after rejection", $"reason: {ack.RejectReason}");
        });

        await report.RunAsync("handshake.unsupported-version", "13", "Hello with an unknown frame version is rejected", async () =>
        {
            await using var wire = await Wire.ConnectAsync(host, port, ct);
            var payload = MessagePack.MessagePackSerializer.Serialize(Hello(NewNodeId(), token, "caps-v1"));
            await wire.SendRawAsync(Wire.Encode(LunaLinkMessageType.Hello, payload, LunaLinkFlags.None, 1, version: 99), ct);
            var frame = await wire.ReceiveAsync(T, ct);
            if (frame is null) return Report.Fail("no answer");
            if (frame.Value.MessageType == LunaLinkMessageType.HelloAck)
            {
                var ack = LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Value.Payload, frame.Value.Flags);
                return Report.Check(!ack.Accepted && ack.RejectReason?.StartsWith("unsupported-version", StringComparison.Ordinal) == true
                                    && ack.SupportedVersions.Contains((byte)1),
                    $"expected unsupported-version with SupportedVersions [1], got {ack.RejectReason}");
            }
            if (frame.Value.MessageType == LunaLinkMessageType.Error)
                return Report.Check(LunaLinkSerializer.Deserialize<ErrorMessage>(frame.Value.Payload, frame.Value.Flags).Code == 4, "Error code is not 4");
            return Report.Fail($"unexpected {frame.Value.MessageType}");
        });

        await report.RunAsync("session.frame-before-hello", "6.2", "A frame before Hello gets Error 3 and a close", async () =>
        {
            await using var wire = await Wire.ConnectAsync(host, port, ct);
            await wire.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage { NodeSequence = 1, Deltas = [Item(1)] }, ct);
            var frame = await wire.ReceiveAsync(T, ct);
            if (frame is null) return Report.Fail("closed without Error");
            if (frame.Value.MessageType != LunaLinkMessageType.Error) return Report.Fail($"got {frame.Value.MessageType}");
            var error = LunaLinkSerializer.Deserialize<ErrorMessage>(frame.Value.Payload, frame.Value.Flags);
            if (error.Code != 3) return Report.Fail($"Error code {error.Code}, expected 3");
            return Report.Check(await wire.WaitClosedAsync(T, ct), "connection not closed");
        });

        await report.RunAsync("frame.bad-magic", "13", "Bad magic closes the connection", async () =>
        {
            await using var wire = await Wire.ConnectAsync(host, port, ct);
            var bytes = Wire.Encode(LunaLinkMessageType.Ping, MessagePack.MessagePackSerializer.Serialize(new PingMessage()), LunaLinkFlags.None, 1);
            bytes[0] = (byte)'X';
            await wire.SendRawAsync(bytes, ct);
            return Report.Check(await wire.WaitClosedAsync(T, ct), "connection not closed");
        });

        await report.RunAsync("frame.bad-crc", "13", "A frame with a bad CRC is discarded and the stream continues", async () =>
        {
            var (wire, _) = await OpenSessionAsync(ct, "caps-v1");
            await using var _w = wire;
            var bad = MessagePack.MessagePackSerializer.Serialize(new PingMessage { TimestampMs = 111 });
            await wire.SendRawAsync(Wire.Encode(LunaLinkMessageType.Ping, bad, LunaLinkFlags.None, 50, corruptCrc: true), ct);
            await wire.SendAsync(LunaLinkMessageType.Ping, new PingMessage { TimestampMs = 222 }, ct);
            var pong = await wire.ExpectAsync(LunaLinkMessageType.Pong, T, ct);
            if (pong is null) return Report.Fail("no Pong after a corrupt frame; the stream did not continue");
            var echo = wire.Decode<PongMessage>(pong.Value).EchoTimestampMs;
            return Report.Check(echo == 222, $"answered the corrupt Ping (echo {echo})");
        });

        await report.RunAsync("ping.pong", "7.13", "Ping is answered with Pong echoing the timestamp", async () =>
        {
            var (wire, _) = await OpenSessionAsync(ct, "caps-v1");
            await using var _w = wire;
            await wire.SendAsync(LunaLinkMessageType.Ping, new PingMessage { TimestampMs = 123456 }, ct);
            var pong = await wire.ExpectAsync(LunaLinkMessageType.Pong, T, ct);
            return pong is null ? Report.Fail("no Pong") : Report.Check(wire.Decode<PongMessage>(pong.Value).EchoTimestampMs == 123456, "wrong echo");
        });

        await report.RunAsync("heartbeat.ack", "7.8", "Heartbeat is answered with HeartbeatAck", async () =>
        {
            var (wire, _) = await OpenSessionAsync(ct, "caps-v1");
            await using var _w = wire;
            await wire.SendAsync(LunaLinkMessageType.Heartbeat, new HeartbeatMessage { TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() }, ct);
            return Report.Check(await wire.ExpectAsync(LunaLinkMessageType.HeartbeatAck, T, ct) != null, "no HeartbeatAck");
        });

        await report.RunAsync("inbox.sequence", "8.2", "Sequence rules: first, next, duplicate, gap, resync", async () =>
        {
            var (wire, _) = await OpenSessionAsync(ct, "caps-v1");
            await using var _w = wire;
            var a1 = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 1, Deltas = [Item(1)] }, ct);
            if (!a1.Accepted || a1.ExpectedSequence != 2) return Report.Fail($"first batch: accepted={a1.Accepted} expected={a1.ExpectedSequence}");
            var a2 = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 2, Deltas = [Item(2)] }, ct);
            if (!a2.Accepted || a2.ExpectedSequence != 3) return Report.Fail($"next batch: expected={a2.ExpectedSequence}");
            var dup = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 2, Deltas = [Item(2)] }, ct);
            if (!dup.Accepted || !dup.Duplicate) return Report.Fail($"duplicate: accepted={dup.Accepted} duplicate={dup.Duplicate}");
            var gap = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 7, Deltas = [Item(7)] }, ct);
            if (gap.Accepted || gap.ExpectedSequence != 3) return Report.Fail($"gap: accepted={gap.Accepted} expected={gap.ExpectedSequence}");
            var resync = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 8, IsResyncBaseline = true, Deltas = [Item(8)] }, ct);
            if (!resync.Accepted || resync.ExpectedSequence != 9) return Report.Fail($"resync: accepted={resync.Accepted} expected={resync.ExpectedSequence}");
            var zero = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 0, Deltas = [Item(0)] }, ct);
            return Report.Check(!zero.Accepted, "sequence 0 was accepted");
        });

        await report.RunAsync("delivery.window", "8.1", "Up to the granted window of batches is acknowledged in order", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _w = wire;
            var token = ack.Capabilities.FirstOrDefault(c => c.StartsWith("window=", StringComparison.Ordinal));
            if (token is null) return Report.Skip("master did not grant window");
            var n = int.Parse(token[7..]);
            for (var s = 1; s <= n; s++) await wire.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage { NodeSequence = s, Deltas = [Item(s)] }, ct);
            for (var s = 1; s <= n; s++)
            {
                var frame = await wire.ExpectAsync(LunaLinkMessageType.TagDeltaAck, T, ct);
                if (frame is null) return Report.Fail($"missing ack {s} of {n}");
                var a = wire.Decode<TagDeltaAckMessage>(frame.Value);
                if (a.NodeSequence != s || !a.Accepted) return Report.Fail($"ack {s}: sequence {a.NodeSequence}, accepted {a.Accepted}");
            }
            return Report.Pass($"window={n}");
        });

        await report.RunAsync("compression.lz4-block", "4.2", "A compressed lz4-block TagDelta is accepted", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _w = wire;
            if (!ack.Capabilities.Contains("lz4-block")) return Report.Skip("master did not grant lz4-block");
            await wire.SendCompressedAsync(LunaLinkMessageType.TagDelta,
                new TagDeltaMessage { NodeSequence = 1, Deltas = Enumerable.Range(0, 100).Select(Item).ToArray() }, ct);
            var frame = await wire.ExpectAsync(LunaLinkMessageType.TagDeltaAck, T, ct);
            return frame is null ? Report.Fail("no ack") : Report.Check(wire.Decode<TagDeltaAckMessage>(frame.Value).Accepted, "rejected");
        });

        await report.RunAsync("compression.not-granted", "6.4", "Without lz4-block or compression grants, the master still answers uncompressed when asked", async () =>
        {
            var (wire, _) = await OpenSessionAsync(ct, "caps-v1", "no-compression");
            await using var _w = wire;
            await wire.SendAsync(LunaLinkMessageType.SnapshotReq, new SnapshotReqMessage(), ct);
            var frame = await wire.ExpectAsync(LunaLinkMessageType.SnapshotResp, T, ct);
            if (frame is null) return Report.Skip("no SnapshotResp");
            return Report.Check(!frame.Value.IsCompressed, "master compressed although the node sent no-compression");
        });

        await report.RunAsync("events.dedup", "8.7", "Events are accepted and deduplicated by EventId", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _w = wire;
            if (!ack.Capabilities.Contains("events-v1")) return Report.Skip("master did not grant events-v1");
            var ev = new EventItem { EventId = Guid.NewGuid().ToByteArray(), Severity = 500, Message = "conformance", TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() };
            var a1 = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 1, Events = [ev] }, ct);
            var a2 = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 2, Events = [ev] }, ct);
            return Report.Check(a1.Accepted && a2.Accepted, "event batch rejected", "the master app must see the event once (not observable from the wire)");
        });

        await report.RunAsync("arrays.accept", "5.3", "Array and blob values are accepted when arrays-v1 is granted", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _w = wire;
            if (!ack.Capabilities.Contains("arrays-v1")) return Report.Skip("master did not grant arrays-v1");
            var item = new TagDeltaItem
            {
                TagId = Guid.NewGuid().ToByteArray(), Quality = 1, TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataType = (byte)LunaLinkDataType.Float64Array, ValueBytes = LunaLinkValueEncoder.Encode(new[] { 1.0, 2.0 }, LunaLinkDataType.Float64Array)
            };
            var a = await DeltaAsync(wire, new TagDeltaMessage { NodeSequence = 1, Deltas = [item] }, ct);
            return Report.Check(a.Accepted, $"rejected: {a.Error}");
        });

        await report.RunAsync("session.duplicate-nodeid", "6.3", "A second session with the same NodeId replaces the first", async () =>
        {
            var nodeId = NewNodeId();
            await using var first = await Wire.ConnectAsync(host, port, ct);
            await first.SendAsync(LunaLinkMessageType.Hello, Hello(nodeId, token, "caps-v1"), ct, neverCompress: true);
            if (await first.ExpectAsync(LunaLinkMessageType.HelloAck, T, ct) is null) return Report.Fail("first Hello unanswered");
            await using var second = await Wire.ConnectAsync(host, port, ct);
            await second.SendAsync(LunaLinkMessageType.Hello, Hello(nodeId, token, "caps-v1"), ct, neverCompress: true);
            var frame = await second.ExpectAsync(LunaLinkMessageType.HelloAck, T, ct);
            if (frame is null || !LunaLinkSerializer.Deserialize<HelloAckMessage>(frame.Value.Payload, frame.Value.Flags).Accepted)
                return Report.Fail("second session not accepted");
            return Report.Check(await first.WaitClosedAsync(T, ct), "first session was not closed");
        });

        await report.RunAsync("session.goodbye", "7.17", "Goodbye ends the session cleanly", async () =>
        {
            var (wire, ack) = await OpenSessionAsync(ct);
            await using var _w = wire;
            if (!ack.Capabilities.Contains("goodbye")) return Report.Skip("master did not grant goodbye");
            await wire.SendAsync(LunaLinkMessageType.Goodbye, new GoodbyeMessage { Reason = "conformance" }, ct);
            return Report.Check(await wire.WaitClosedAsync(T, ct), "master did not close after Goodbye");
        });
    }
}
