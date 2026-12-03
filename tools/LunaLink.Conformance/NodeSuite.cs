using System.Net;
using System.Net.Sockets;

namespace LunaLink.Conformance;

/// <summary>
/// Checks a node implementation. The tool plays the master on a port the node connects to.
/// The node must publish values on its own (any tag, at least one value every few seconds).
/// </summary>
internal sealed class NodeSuite(int port, string? token, TimeSpan timeout, Report report)
{
    private TcpListener? _listener;
    private Wire? _wire;
    private HelloMessage? _hello;
    private string[] _granted = [];
    private int _heartbeatSeconds = 2;
    private long _lastAcked;
    private int _window = 1;

    private async Task<Wire?> AcceptAsync(TimeSpan wait, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(wait);
        try { return new Wire(await _listener!.AcceptTcpClientAsync(cts.Token)); }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested) { return null; }
    }

    private string[] Grant(string[] offer)
    {
        var granted = new List<string> { "caps-v1" };
        foreach (var t in new[] { "goodbye", "lz4-block", "events-v1", "browse-v1", "arrays-v1" })
            if (offer.Contains(t)) granted.Add(t);
        var w = offer.FirstOrDefault(o => o.StartsWith("window=", StringComparison.Ordinal));
        if (w != null && int.TryParse(w[7..], out var n) && n >= 1)
        {
            _window = Math.Min(n, 8);
            granted.Add($"window={_window}");
        }
        if (offer.Contains("no-compression")) granted.Add("no-compression");
        return granted.ToArray();
    }

    private async Task<HelloMessage?> HandshakeAsync(Wire wire, CancellationToken ct)
    {
        var frame = await wire.ReceiveAsync(TimeSpan.FromSeconds(10), ct);
        if (frame is null || frame.Value.MessageType != LunaLinkMessageType.Hello) return null;
        var hello = LunaLinkSerializer.Deserialize<HelloMessage>(frame.Value.Payload, frame.Value.Flags);
        _granted = Grant(hello.Capabilities);
        await wire.SendAsync(LunaLinkMessageType.HelloAck, new HelloAckMessage
        {
            Accepted = true, AssignedNodeId = hello.NodeId, ServerTimeMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            HeartbeatIntervalSeconds = _heartbeatSeconds, Capabilities = _granted, SupportedVersions = [1]
        }, ct, neverCompress: true);
        wire.Lz4Block = _granted.Contains("lz4-block");
        wire.AllowCompression = !_granted.Contains("no-compression");
        return hello;
    }

    /// <summary>Next TagDelta from the node, answering everything else as a master would.</summary>
    private async Task<TagDeltaMessage?> NextDeltaAsync(TimeSpan wait, CancellationToken ct)
    {
        var frame = await _wire!.ExpectAsync(LunaLinkMessageType.TagDelta, wait, ct, asMaster: true);
        return frame is null ? null : _wire.Decode<TagDeltaMessage>(frame.Value);
    }

    private Task AckAsync(long seq, bool accepted, long expected, string? error, CancellationToken ct) =>
        _wire!.SendAsync(LunaLinkMessageType.TagDeltaAck, new TagDeltaAckMessage
        {
            NodeSequence = seq, Accepted = accepted, ExpectedSequence = expected, Error = error
        }, ct);

    public async Task RunAsync(CancellationToken ct)
    {
        _listener = new TcpListener(IPAddress.Any, port);
        _listener.Start();
        Console.WriteLine($"Waiting up to {timeout.TotalSeconds:F0} s for the node under test on port {port}...");
        try
        {
            await RunChecksAsync(ct);
        }
        finally
        {
            if (_wire != null) await _wire.DisposeAsync();
            _listener.Stop();
        }
    }

    private async Task RunChecksAsync(CancellationToken ct)
    {
        await report.RunAsync("handshake.hello", "7.1", "The node opens with an uncompressed version-1 Hello", async () =>
        {
            _wire = await AcceptAsync(timeout, ct);
            if (_wire is null) return Report.Fail("no node connected");
            _hello = await HandshakeAsync(_wire, ct);
            if (_hello is null) return Report.Fail("first frame was not a Hello");
            if (string.IsNullOrWhiteSpace(_hello.NodeId)) return Report.Fail("NodeId is empty");
            if (token != null && _hello.AuthToken != token) return Report.Fail("AuthToken does not match --token");
            return Report.Pass($"node {_hello.NodeId}, offer: {string.Join(' ', _hello.Capabilities)}");
        });
        if (_hello is null) return;

        await report.RunAsync("handshake.tokens-known", "16", "Offered tokens are registered or use the x- prefix", () =>
        {
            string[] known = ["tag-delta", "heartbeat", "snapshot", "write", "history-sync-v1", "no-compression", "goodbye", "lz4-block", "no-crc", "master-delta", "browse-v1", "events-v1", "arrays-v1"];
            var unknown = _hello.Capabilities.Where(c => !known.Contains(c) && !c.StartsWith("window=", StringComparison.Ordinal)
                                                         && !c.StartsWith("max-payload=", StringComparison.Ordinal)
                                                         && !c.StartsWith("x-", StringComparison.Ordinal)).ToList();
            return Task.FromResult(Report.Check(unknown.Count == 0, $"unregistered tokens: {string.Join(' ', unknown)}"));
        });

        await report.RunAsync("liveness.heartbeat", "6.6", "The node sends Heartbeat or Ping within the granted interval", async () =>
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(_heartbeatSeconds * 3 + 1);
            while (DateTime.UtcNow < deadline)
            {
                var frame = await _wire!.ReceiveAsync(deadline - DateTime.UtcNow, ct);
                if (frame is null) return Report.Fail("connection closed");
                if (frame.Value.MessageType is LunaLinkMessageType.Heartbeat or LunaLinkMessageType.Ping)
                {
                    await _wire.AnswerAsMasterAsync(frame.Value, ct);
                    return Report.Pass(frame.Value.MessageType.ToString());
                }
                if (frame.Value.MessageType == LunaLinkMessageType.TagDelta)
                {
                    var d = _wire.Decode<TagDeltaMessage>(frame.Value);
                    await AckAsync(d.NodeSequence, true, d.NodeSequence + 1, null, ct);
                    _lastAcked = Math.Max(_lastAcked, d.NodeSequence);
                }
                else await _wire.AnswerAsMasterAsync(frame.Value, ct);
            }
            return Report.Fail($"nothing within {_heartbeatSeconds * 3 + 1} s");
        });

        TagDeltaMessage? first = null;
        await report.RunAsync("delivery.sequence", "8.1", "TagDelta batches carry consecutive NodeSequence values", async () =>
        {
            first = await NextDeltaAsync(timeout, ct);
            if (first is null) return Report.Skip("the node published no values");
            if (first.NodeSequence <= 0) return Report.Fail($"NodeSequence {first.NodeSequence}");
            await AckAsync(first.NodeSequence, true, first.NodeSequence + 1, null, ct);
            var second = await NextDeltaAsync(timeout, ct);
            if (second is null) return Report.Skip("only one batch was published");
            if (second.NodeSequence != first.NodeSequence + 1) return Report.Fail($"{first.NodeSequence} then {second.NodeSequence}");
            await AckAsync(second.NodeSequence, true, second.NodeSequence + 1, null, ct);
            _lastAcked = second.NodeSequence;
            return Report.Pass($"{first.NodeSequence}, {second.NodeSequence}");
        });

        await report.RunAsync("delivery.retry-after-nack", "8.2", "After Accepted=false the node sends the same sequence again", async () =>
        {
            var batch = await NextDeltaAsync(timeout, ct);
            if (batch is null) return Report.Skip("no further batch");
            await AckAsync(batch.NodeSequence, false, batch.NodeSequence, "processing-failed", ct);
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(40);
            while (DateTime.UtcNow < deadline)
            {
                var again = await NextDeltaAsync(deadline - DateTime.UtcNow, ct);
                if (again is null) break;
                if (again.NodeSequence == batch.NodeSequence)
                {
                    await AckAsync(again.NodeSequence, true, again.NodeSequence + 1, null, ct);
                    _lastAcked = again.NodeSequence;
                    return Report.Pass();
                }
                if (again.NodeSequence < batch.NodeSequence) continue;
                // Later batches of a window: a master discards them while it waits for the retry.
                await AckAsync(again.NodeSequence, false, batch.NodeSequence, "sequence gap", ct);
            }
            return Report.Fail($"sequence {batch.NodeSequence} was not sent again");
        });

        await report.RunAsync("delivery.window-respected", "8.1", "The node never has more unacknowledged batches than the window", async () =>
        {
            var outstanding = new List<long>();
            var max = 0;
            // Withhold acks for 3 s, below the 5 s reference ACK timeout, so a node does not reconnect meanwhile.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(3);
            // Withhold acks: the node must stop at the window.
            while (DateTime.UtcNow < deadline)
            {
                var left = deadline - DateTime.UtcNow;
                if (left <= TimeSpan.Zero) break;
                var d = await NextDeltaAsync(left, ct);
                if (d is null) break;
                outstanding.Add(d.NodeSequence);
                max = Math.Max(max, outstanding.Distinct().Count());
                if (max > _window) return Report.Fail($"{max} batches outstanding with window {_window}");
            }
            foreach (var s in outstanding.Distinct().Order())
            {
                await AckAsync(s, true, s + 1, null, ct);
                _lastAcked = s;
            }
            return max == 0 ? Report.Skip("no batches while acks were withheld") : Report.Pass($"at most {max} outstanding, window {_window}");
        });

        await report.RunAsync("browse.answer", "7.18", "BrowseReq is answered with a BrowseResp carrying the RequestId", async () =>
        {
            if (!_granted.Contains("browse-v1")) return Report.Skip("node did not offer browse-v1");
            await _wire!.SendAsync(LunaLinkMessageType.BrowseReq, new BrowseReqMessage { RequestId = "conf-1", MaxItems = 50 }, ct);
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (DateTime.UtcNow < deadline)
            {
                var frame = await _wire.ReceiveAsync(deadline - DateTime.UtcNow, ct);
                if (frame is null) break;
                if (frame.Value.MessageType == LunaLinkMessageType.BrowseResp)
                {
                    var resp = _wire.Decode<BrowseRespMessage>(frame.Value);
                    return Report.Check(resp.RequestId == "conf-1" && resp.Tags.Length <= 50, "wrong RequestId or more items than MaxItems",
                        $"{resp.Tags.Length} tags");
                }
                if (frame.Value.MessageType == LunaLinkMessageType.TagDelta)
                {
                    var d = _wire.Decode<TagDeltaMessage>(frame.Value);
                    await AckAsync(d.NodeSequence, true, d.NodeSequence + 1, null, ct);
                    _lastAcked = d.NodeSequence;
                }
                else await _wire.AnswerAsMasterAsync(frame.Value, ct);
            }
            return Report.Fail("no BrowseResp");
        });

        await report.RunAsync("session.reconnect", "6.6", "After Error ShuttingDown the node reconnects and resumes the sequence", async () =>
        {
            await _wire!.SendAsync(LunaLinkMessageType.Error, new ErrorMessage { Code = 8, Message = "conformance restart" }, ct);
            await _wire.DisposeAsync();
            _wire = await AcceptAsync(TimeSpan.FromSeconds(60), ct);
            if (_wire is null) return Report.Fail("no reconnect within 60 s");
            var hello = await HandshakeAsync(_wire, ct);
            if (hello is null) return Report.Fail("no Hello after reconnect");
            if (hello.NodeId != _hello.NodeId) return Report.Fail($"NodeId changed to {hello.NodeId}");
            var d = await NextDeltaAsync(TimeSpan.FromSeconds(Math.Min(30, timeout.TotalSeconds)), ct);
            if (d is null) return Report.Pass("reconnected; no batch to compare");
            await AckAsync(d.NodeSequence, true, d.NodeSequence + 1, null, ct);
            return Report.Check(d.NodeSequence > _lastAcked || d.IsResyncBaseline,
                $"sequence restarted at {d.NodeSequence} after {_lastAcked} was acknowledged (spec 8.6)", $"resumed at {d.NodeSequence}");
        });
    }
}
