using System.Buffers;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace LunaLink.Bridge.Mqtt;

/// <summary>One MQTT connection with automatic reconnect, a per-connect will and a subscription list.</summary>
internal sealed class MqttLink : IAsyncDisposable
{
    private static readonly MqttClientFactory Factory = new();

    private readonly LunaLinkMqttBridgeOptions _options;
    private readonly string _clientId;
    private readonly ILogger _log;
    private readonly IMqttClient _client;
    private readonly CancellationTokenSource _cts = new();
    private readonly List<(string Topic, int Qos)> _subscriptions = new();
    private int _loopRunning;
    private volatile bool _closing;

    /// <summary>Called before every connect attempt to build the last will (null for none).</summary>
    public Func<MqttApplicationMessage?>? WillProvider { get; set; }

    /// <summary>Called after every successful connect and subscribe.</summary>
    public Func<Task>? Connected { get; set; }

    /// <summary>Called for every received message. Keep it short.</summary>
    public Func<string, byte[], Task>? MessageReceived { get; set; }

    public bool IsConnected => _client.IsConnected;

    public MqttLink(LunaLinkMqttBridgeOptions options, string clientId, ILogger log)
    {
        _options = options;
        _clientId = clientId;
        _log = log;
        _client = Factory.CreateMqttClient();
        _client.ApplicationMessageReceivedAsync += async e =>
        {
            var handler = MessageReceived;
            if (handler == null) return;
            try { await handler(e.ApplicationMessage.Topic, e.ApplicationMessage.Payload.ToArray()); }
            catch (Exception ex) { _log.LogWarning(ex, "MQTT message handler failed for topic {Topic}.", e.ApplicationMessage.Topic); }
        };
        _client.DisconnectedAsync += _ =>
        {
            if (!_closing)
            {
                _log.LogWarning("MQTT connection {ClientId} lost, reconnecting.", _clientId);
                StartConnectLoop();
            }
            return Task.CompletedTask;
        };
    }

    public void Subscribe(string topic, int qos) => _subscriptions.Add((topic, qos));

    public void StartConnectLoop()
    {
        if (_closing || Interlocked.Exchange(ref _loopRunning, 1) == 1) return;
        _ = Task.Run(async () =>
        {
            try
            {
                while (!_closing && !_client.IsConnected)
                {
                    try { await ConnectOnceAsync(_cts.Token); }
                    catch (OperationCanceledException) when (_closing) { return; }
                    catch (Exception ex)
                    {
                        _log.LogWarning("MQTT connect of {ClientId} to {Host}:{Port} failed: {Error}", _clientId, _options.Host, _options.Port, ex.Message);
                        try { await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, _options.ReconnectDelaySeconds)), _cts.Token); }
                        catch (OperationCanceledException) { return; }
                    }
                }
            }
            finally
            {
                Interlocked.Exchange(ref _loopRunning, 0);
            }
            if (!_closing && !_client.IsConnected) StartConnectLoop();
        });
    }

    private async Task ConnectOnceAsync(CancellationToken ct)
    {
        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(_options.Host, _options.Port)
            .WithClientId(_clientId)
            .WithProtocolVersion(MQTTnet.Formatter.MqttProtocolVersion.V311)
            .WithCleanSession(true)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(Math.Max(1, _options.KeepAliveSeconds)));
        if (!string.IsNullOrEmpty(_options.Username))
            builder.WithCredentials(_options.Username, _options.Password ?? "");
        if (_options.UseTls)
            builder.WithTlsOptions(t =>
            {
                t.UseTls();
                if (_options.AllowUntrustedCertificates) t.WithCertificateValidationHandler(_ => true);
            });
        var will = WillProvider?.Invoke();
        if (will != null)
            builder.WithWillTopic(will.Topic)
                .WithWillPayload(will.Payload.ToArray())
                .WithWillQualityOfServiceLevel(will.QualityOfServiceLevel)
                .WithWillRetain(will.Retain);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        await _client.ConnectAsync(builder.Build(), timeout.Token);
        foreach (var (topic, qos) in _subscriptions)
        {
            var sub = Factory.CreateSubscribeOptionsBuilder()
                .WithTopicFilter(f => f.WithTopic(topic).WithQualityOfServiceLevel((MqttQualityOfServiceLevel)qos))
                .Build();
            await _client.SubscribeAsync(sub, timeout.Token);
        }
        _log.LogInformation("MQTT connection {ClientId} established to {Host}:{Port}.", _clientId, _options.Host, _options.Port);
        if (Connected != null) await Connected();
    }

    public async Task PublishAsync(string topic, byte[] payload, int qos, bool retain, CancellationToken ct = default)
    {
        if (!_client.IsConnected) throw new InvalidOperationException("MQTT connection is not established.");
        var msg = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)qos)
            .WithRetainFlag(retain)
            .Build();
        await _client.PublishAsync(msg, ct);
    }

    /// <summary>Clean MQTT DISCONNECT: the broker does not send the will.</summary>
    public async Task CloseAsync()
    {
        _closing = true;
        _cts.Cancel();
        try
        {
            if (_client.IsConnected)
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await _client.DisconnectAsync(new MqttClientDisconnectOptions { Reason = MqttClientDisconnectOptionsReason.NormalDisconnection }, timeout.Token);
            }
        }
        catch (Exception ex) { _log.LogDebug(ex, "MQTT disconnect of {ClientId} failed.", _clientId); }
        _client.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (!_closing) await CloseAsync();
        _cts.Dispose();
    }
}
