using System.Text.Json;
using System.Threading.Channels;
using Google.Protobuf;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;
using Org.Eclipse.Tahu.Protobuf;
using Metric = Org.Eclipse.Tahu.Protobuf.Payload.Types.Metric;

namespace LunaLink.Bridge.Mqtt;

/// <summary>
/// One LunaLink node presented as one Sparkplug B edge node, with its own MQTT connection (and therefore its own
/// NDEATH will). All state is touched only by one worker task, in queue order.
/// </summary>
internal sealed class SparkplugEdgeSession : IAsyncDisposable
{
    private abstract record Work;
    private sealed record LoadWork : Work;
    private sealed record BirthWork(bool Rescan, int Epoch = -1) : Work;
    private sealed record DataWork(IReadOnlyList<LunaLinkDataPoint> Points) : Work;
    private sealed record CommandWork(byte[] Payload) : Work;
    private sealed record HostWork(bool Online) : Work;
    private sealed record DeathWork(LunaLinkDisconnectReason Reason) : Work;

    private readonly string _nodeId;
    private readonly string _edgeNodeId;
    private readonly LunaLinkNodeTracker _tracker;
    private readonly LunaLinkMqttBridgeOptions _options;
    private readonly ILogger _log;
    private readonly Func<long> _nextBdSeq;
    private readonly MqttLink _link;
    private readonly Channel<Work> _queue = Channel.CreateUnbounded<Work>();
    private readonly Task _worker;
    private readonly TagIndex _tags = new();
    private readonly CancellationTokenSource _cts = new();
    private int _pendingData;
    private long _droppedBatches;

    // Worker state.
    private long _bdSeq;
    private long _seq;
    private int _epoch;
    private int _birthEpoch = -1;
    private bool _inventoryLoaded;
    private bool _birthed;
    private bool _hostOnline;
    private bool _dead;

    private string Topic(string messageType) => $"{SparkplugCodec.Namespace}/{_options.GroupId}/{messageType}/{_edgeNodeId}";

    public string NodeId => _nodeId;

    public SparkplugEdgeSession(string nodeId, LunaLinkNodeTracker tracker, LunaLinkMqttBridgeOptions options,
        ILogger log, Func<long> nextBdSeq)
    {
        _nodeId = nodeId;
        _edgeNodeId = options.EdgeNodeId(nodeId);
        _tracker = tracker;
        _options = options;
        _log = log;
        _nextBdSeq = nextBdSeq;
        _link = new MqttLink(options, $"{options.ClientIdPrefix}-{_edgeNodeId}", log)
        {
            WillProvider = BuildWill,
            Connected = () => { Enqueue(new BirthWork(false, Volatile.Read(ref _epoch))); return Task.CompletedTask; },
            MessageReceived = OnMessage
        };
        _link.Subscribe(Topic("NCMD"), 1);
        if (!string.IsNullOrEmpty(options.HostApplicationId))
            _link.Subscribe($"{SparkplugCodec.Namespace}/STATE/{options.HostApplicationId}", 1);
        else
            _hostOnline = true;
        _worker = Task.Run(RunAsync);
        Enqueue(new LoadWork());
        _link.StartConnectLoop();
    }

    // The will is built for every connect attempt, so its bdSeq matches the NBIRTH that follows the connect.
    private MqttApplicationMessage BuildWill()
    {
        _bdSeq = _nextBdSeq();
        Interlocked.Increment(ref _epoch);
        return new MqttApplicationMessageBuilder()
            .WithTopic(Topic("NDEATH"))
            .WithPayload(BuildDeathPayload(_bdSeq).ToByteArray())
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag(false)
            .Build();
    }

    private static Payload BuildDeathPayload(long bdSeq)
    {
        var p = new Payload { Timestamp = SparkplugCodec.NowMs() };
        p.Metrics.Add(new Metric { Name = SparkplugCodec.BdSeqMetric, Datatype = (uint)DataType.Int64, LongValue = (ulong)bdSeq });
        return p;
    }

    private void Enqueue(Work work)
    {
        if (!_dead) _queue.Writer.TryWrite(work);
    }

    public void RequestRebirth(bool rescan) => Enqueue(new BirthWork(rescan));

    public void EnqueueData(IReadOnlyList<LunaLinkDataPoint> points)
    {
        if (Volatile.Read(ref _pendingData) >= _options.QueueCapacity)
        {
            if (Interlocked.Increment(ref _droppedBatches) % 100 == 1)
                _log.LogWarning("Sparkplug queue of node '{NodeId}' is full, dropping value batches ({Dropped} so far).", _nodeId, _droppedBatches);
            return;
        }
        Interlocked.Increment(ref _pendingData);
        Enqueue(new DataWork(points));
    }

    /// <summary>Publishes NDEATH, closes the MQTT connection cleanly and stops the worker.</summary>
    public async Task StopAsync(LunaLinkDisconnectReason reason)
    {
        if (_dead) return;
        Enqueue(new DeathWork(reason));
        _queue.Writer.TryComplete();
        await _worker.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);
    }

    private Task OnMessage(string topic, byte[] payload)
    {
        if (topic == Topic("NCMD")) Enqueue(new CommandWork(payload));
        else if (topic.StartsWith($"{SparkplugCodec.Namespace}/STATE/", StringComparison.Ordinal))
        {
            try
            {
                using var doc = JsonDocument.Parse(payload);
                if (doc.RootElement.TryGetProperty("online", out var online))
                    Enqueue(new HostWork(online.ValueKind == JsonValueKind.True));
            }
            catch (JsonException)
            {
                // Sparkplug 2.x hosts publish the plain strings ONLINE and OFFLINE.
                var text = System.Text.Encoding.UTF8.GetString(payload).Trim();
                if (text.Equals("ONLINE", StringComparison.OrdinalIgnoreCase)) Enqueue(new HostWork(true));
                else if (text.Equals("OFFLINE", StringComparison.OrdinalIgnoreCase)) Enqueue(new HostWork(false));
            }
        }
        return Task.CompletedTask;
    }

    private async Task RunAsync()
    {
        await foreach (var work in _queue.Reader.ReadAllAsync())
        {
            try
            {
                switch (work)
                {
                    case LoadWork: await LoadInventoryAsync(); break;
                    case BirthWork b: await HandleBirthAsync(b.Rescan, b.Epoch); break;
                    case DataWork d:
                        Interlocked.Decrement(ref _pendingData);
                        await HandleDataAsync(d.Points);
                        break;
                    case CommandWork c: await HandleCommandAsync(c.Payload); break;
                    case HostWork h: await HandleHostAsync(h.Online); break;
                    case DeathWork dw:
                        await HandleDeathAsync(dw.Reason);
                        return;
                }
            }
            catch (Exception ex)
            {
                _log.LogWarning(ex, "Sparkplug edge node '{Edge}' failed to process {Work}.", _edgeNodeId, work.GetType().Name);
            }
        }
        if (!_dead) await HandleDeathAsync(LunaLinkDisconnectReason.ServerStopping);
    }

    private async Task LoadInventoryAsync()
    {
        _inventoryLoaded = true;
        var inventory = await TagIndex.BrowseAsync(_tracker, _nodeId, _options, _log, _cts.Token);
        if (inventory == null) return;
        // Keep known values of tags that survive a rescan.
        var old = _tags.All.ToDictionary(t => t.Key);
        _tags.Clear();
        foreach (var inv in inventory)
        {
            var meta = TagIndex.FromInventory(inv);
            if (old.TryGetValue(meta.Key, out var previous) && previous.HasValue)
            {
                meta.Value = previous.Value;
                meta.Timestamp = previous.Timestamp;
                meta.Quality = previous.Quality;
                meta.HasValue = true;
            }
            _tags.Add(meta);
        }
        foreach (var leftover in old.Values.Where(o => _tags.FindByKey(o.Key) == null)) _tags.Add(leftover);
    }

    private bool BirthIsCurrent => _birthed && _birthEpoch == Volatile.Read(ref _epoch);

    private async Task HandleBirthAsync(bool rescan, int epoch = -1)
    {
        // A connect-triggered birth is skipped when another trigger (a host STATE message) already sent it.
        if (epoch >= 0 && BirthIsCurrent && _birthEpoch == epoch) return;
        if (rescan || !_inventoryLoaded) await LoadInventoryAsync();
        await PublishBirthAsync();
    }

    private async Task PublishBirthAsync()
    {
        if (!_link.IsConnected || !_hostOnline) { _birthed = false; return; }
        var epoch = Volatile.Read(ref _epoch);
        _seq = 0;
        var payload = new Payload { Timestamp = SparkplugCodec.NowMs(), Seq = 0 };
        payload.Metrics.Add(new Metric { Name = SparkplugCodec.BdSeqMetric, Datatype = (uint)DataType.Int64, LongValue = (ulong)_bdSeq });
        payload.Metrics.Add(new Metric { Name = SparkplugCodec.RebirthMetric, Datatype = (uint)DataType.Boolean, BooleanValue = false });
        foreach (var tag in _tags.All)
        {
            var m = new Metric
            {
                Name = tag.Key,
                Timestamp = tag.HasValue ? (ulong)tag.Timestamp.ToUnixTimeMilliseconds() : SparkplugCodec.NowMs(),
                Properties = SparkplugCodec.BuildBirthProperties(tag)
            };
            if (tag.HasValue) SparkplugCodec.SetValue(m, tag.Type, tag.Value);
            else { m.Datatype = (uint)SparkplugCodec.ToSparkplugType(tag.Type); m.IsNull = true; }
            payload.Metrics.Add(m);
        }
        await _link.PublishAsync(Topic("NBIRTH"), payload.ToByteArray(), _options.SparkplugQualityOfService, false, _cts.Token);
        _birthEpoch = epoch;
        _birthed = true;
        _log.LogInformation("NBIRTH of edge node '{Edge}' (node '{NodeId}'): {Count} metrics, bdSeq {BdSeq}.", _edgeNodeId, _nodeId, _tags.Count, _bdSeq);
    }

    private async Task HandleDataAsync(IReadOnlyList<LunaLinkDataPoint> points)
    {
        var changed = new List<(TagMeta Tag, LunaLinkDataPoint Point)>(points.Count);
        var discovered = false;
        foreach (var p in points)
        {
            var tag = _tags.Find(p.TagId, p.TagName);
            if (tag == null)
            {
                tag = TagIndex.FromPoint(p);
                _tags.Add(tag);
                discovered = true;
            }
            tag.Value = p.Value;
            tag.Timestamp = p.Timestamp;
            tag.Quality = p.Quality;
            tag.HasValue = true;
            changed.Add((tag, p));
        }

        if (!BirthIsCurrent || !_link.IsConnected) return;

        // A metric that was not in the NBIRTH must be introduced by a new NBIRTH (spec: no unknown metrics in NDATA).
        if (discovered)
        {
            await PublishBirthAsync();
            return;
        }

        for (var offset = 0; offset < changed.Count; offset += _options.MaxMetricsPerMessage)
        {
            _seq = (_seq + 1) & 0xFF;
            var payload = new Payload { Timestamp = SparkplugCodec.NowMs(), Seq = (ulong)_seq };
            foreach (var (tag, p) in changed.Skip(offset).Take(_options.MaxMetricsPerMessage))
            {
                var m = new Metric
                {
                    Name = tag.Key,
                    Timestamp = (ulong)p.Timestamp.ToUnixTimeMilliseconds(),
                    Properties = SparkplugCodec.BuildDataProperties(p.Quality)
                };
                SparkplugCodec.SetValue(m, tag.Type, p.Value);
                payload.Metrics.Add(m);
            }
            await _link.PublishAsync(Topic("NDATA"), payload.ToByteArray(), _options.SparkplugQualityOfService, false, _cts.Token);
        }
    }

    private async Task HandleHostAsync(bool online)
    {
        if (online == _hostOnline) return;
        _hostOnline = online;
        if (online) await HandleBirthAsync(false);
        else _birthed = false;
    }

    private async Task HandleCommandAsync(byte[] bytes)
    {
        Payload cmd;
        try { cmd = Payload.Parser.ParseFrom(bytes); }
        catch (InvalidProtocolBufferException ex)
        {
            _log.LogWarning("Ignoring undecodable NCMD for '{Edge}': {Error}", _edgeNodeId, ex.Message);
            return;
        }

        foreach (var metric in cmd.Metrics)
        {
            if (metric.Name == SparkplugCodec.RebirthMetric)
            {
                if (metric.ValueCase == Metric.ValueOneofCase.BooleanValue && metric.BooleanValue) await HandleBirthAsync(true);
                continue;
            }
            var tag = _tags.FindByKey(metric.Name);
            if (tag == null)
            {
                _log.LogWarning("NCMD for '{Edge}' names unknown metric '{Metric}'; ignored.", _edgeNodeId, metric.Name);
                continue;
            }
            if (!tag.Writable)
            {
                _log.LogWarning("NCMD for '{Edge}' writes metric '{Metric}' which is not writable; refused.", _edgeNodeId, metric.Name);
                continue;
            }
            object? value;
            try { value = SparkplugCodec.ReadValue(metric, tag.Type); }
            catch (Exception ex) when (ex is InvalidCastException or FormatException or OverflowException)
            {
                _log.LogWarning("NCMD for '{Edge}': value of '{Metric}' does not fit {Type}: {Error}", _edgeNodeId, metric.Name, tag.Type, ex.Message);
                continue;
            }
            // The master waits up to 5 seconds for the node, so the write must not block the data flow.
            _ = WriteAsync(tag, value);
        }
    }

    private async Task WriteAsync(TagMeta tag, object? value)
    {
        try
        {
            var result = await _tracker.SendWriteCommandWithResultAsync(_nodeId, new TagWriteCmdMessage
            {
                TagId = (tag.TagId ?? Guid.Empty).ToByteArray(),
                TagName = tag.TagName ?? tag.Key,
                DataType = (byte)tag.Type,
                ValueBytes = LunaLinkValueEncoder.Encode(value, tag.Type)
            }, _cts.Token);
            if (result.Status != LunaLinkWriteStatus.Succeeded)
                _log.LogWarning("Write from Sparkplug host to '{Metric}' of node '{NodeId}' ended with {Status}: {Error}",
                    tag.Key, _nodeId, result.Status, result.ErrorMessage);
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "Write from Sparkplug host to '{Metric}' of node '{NodeId}' failed.", tag.Key, _nodeId);
        }
    }

    private async Task HandleDeathAsync(LunaLinkDisconnectReason reason)
    {
        _dead = true;
        try
        {
            if (_link.IsConnected && BirthIsCurrent)
            {
                // A clean MQTT DISCONNECT does not trigger the will, so NDEATH is sent explicitly.
                await _link.PublishAsync(Topic("NDEATH"), BuildDeathPayload(_bdSeq).ToByteArray(), 1, false, CancellationToken.None);
                _log.LogInformation("NDEATH of edge node '{Edge}' (node '{NodeId}', {Reason}).", _edgeNodeId, _nodeId, reason);
            }
        }
        catch (Exception ex) { _log.LogWarning(ex, "Could not publish NDEATH for '{Edge}'.", _edgeNodeId); }
        await _link.CloseAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(LunaLinkDisconnectReason.ServerStopping);
        _cts.Cancel();
        _cts.Dispose();
    }
}
