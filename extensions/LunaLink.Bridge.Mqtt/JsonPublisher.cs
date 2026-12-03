using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace LunaLink.Bridge.Mqtt;

/// <summary>JSON mode: one shared MQTT connection, one topic per tag.</summary>
internal sealed class JsonPublisher : IAsyncDisposable
{
    private sealed record Item(string NodeId, IReadOnlyList<LunaLinkDataPoint> Points);

    private readonly LunaLinkNodeTracker _tracker;
    private readonly LunaLinkMqttBridgeOptions _options;
    private readonly ILogger _log;
    private readonly MqttLink _link;
    private readonly Channel<Func<Task>> _queue = Channel.CreateUnbounded<Func<Task>>();
    private readonly ConcurrentDictionary<string, TagIndex> _indexes = new();
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _worker;
    private int _pending;
    private string Prefix => _options.TopicPrefix.Trim('/');

    public JsonPublisher(LunaLinkNodeTracker tracker, LunaLinkMqttBridgeOptions options, ILogger log)
    {
        _tracker = tracker;
        _options = options;
        _log = log;
        _link = new MqttLink(options, $"{options.ClientIdPrefix}-json", log)
        {
            WillProvider = () => new MqttApplicationMessageBuilder()
                .WithTopic($"{Prefix}/$bridge/status")
                .WithPayload(Encoding.UTF8.GetBytes("""{"online":false}"""))
                .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)options.QualityOfService)
                .WithRetainFlag(true)
                .Build(),
            Connected = () =>
            {
                Post(PublishBridgeOnlineAsync);
                return Task.CompletedTask;
            }
        };
        _worker = Task.Run(RunAsync);
        _link.StartConnectLoop();
    }

    private Task PublishBridgeOnlineAsync() => _link.PublishAsync($"{Prefix}/$bridge/status",
        Encoding.UTF8.GetBytes("""{"online":true}"""), _options.QualityOfService, true, _cts.Token);

    private void Post(Func<Task> work) => _queue.Writer.TryWrite(work);

    private async Task RunAsync()
    {
        await foreach (var work in _queue.Reader.ReadAllAsync())
        {
            try { await work(); }
            catch (Exception ex) { _log.LogWarning("JSON publish failed: {Error}", ex.Message); }
        }
    }

    /// <summary>Loads the tag paths of a node in the background; values published meanwhile use the tag name or id.</summary>
    public void NodeSeen(string nodeId)
    {
        Post(() => PublishStatusAsync(nodeId, true, null));
        _ = Task.Run(async () =>
        {
            try
            {
                var inventory = await TagIndex.BrowseAsync(_tracker, nodeId, _options, _log, _cts.Token);
                if (inventory == null) return;
                var index = new TagIndex();
                foreach (var inv in inventory) index.Add(TagIndex.FromInventory(inv));
                _indexes[nodeId] = index;
            }
            catch (OperationCanceledException) { }
        });
    }

    public void NodeGone(string nodeId, LunaLinkDisconnectReason reason)
    {
        _indexes.TryRemove(nodeId, out _);
        Post(() => PublishStatusAsync(nodeId, false, reason));
    }

    private Task PublishStatusAsync(string nodeId, bool online, LunaLinkDisconnectReason? reason)
    {
        if (!_link.IsConnected) return Task.CompletedTask;
        var json = JsonSerializer.Serialize(new { online, reason = reason?.ToString(), timestamp = DateTimeOffset.UtcNow });
        return _link.PublishAsync($"{Prefix}/{Segment(nodeId)}/$status", Encoding.UTF8.GetBytes(json),
            _options.QualityOfService, true, _cts.Token);
    }

    public void Enqueue(string nodeId, IReadOnlyList<LunaLinkDataPoint> points)
    {
        if (Volatile.Read(ref _pending) >= _options.QueueCapacity) return;
        Interlocked.Increment(ref _pending);
        Post(async () =>
        {
            Interlocked.Decrement(ref _pending);
            if (!_link.IsConnected) return;
            _indexes.TryGetValue(nodeId, out var index);
            foreach (var p in points)
            {
                var meta = index?.Find(p.TagId, p.TagName);
                var key = meta?.Key ?? TagIndex.KeyFor(p.TagId, p.TagName);
                var json = JsonSerializer.Serialize(new
                {
                    value = p.Value,
                    quality = p.Quality.ToString(),
                    timestamp = p.Timestamp,
                    dataType = p.DataType.ToString(),
                    tagId = p.TagId,
                    name = meta?.TagName ?? p.TagName,
                    unit = meta?.Unit
                });
                await _link.PublishAsync($"{Prefix}/{Segment(nodeId)}/{TopicKey(key)}", Encoding.UTF8.GetBytes(json),
                    _options.QualityOfService, _options.Retain, _cts.Token);
            }
        });
    }

    internal static string Segment(string s) => string.IsNullOrEmpty(s) ? "_" : s.Replace('/', '_').Replace('+', '_').Replace('#', '_');

    internal static string TopicKey(string key)
    {
        var parts = key.Split('/', StringSplitOptions.RemoveEmptyEntries).Select(Segment);
        var topic = string.Join('/', parts);
        return topic.Length == 0 ? "_" : topic;
    }

    public async ValueTask DisposeAsync()
    {
        _queue.Writer.TryComplete();
        try { await _worker.WaitAsync(TimeSpan.FromSeconds(5)); } catch (TimeoutException) { }
        _cts.Cancel();
        await _link.CloseAsync();
        _cts.Dispose();
    }
}
