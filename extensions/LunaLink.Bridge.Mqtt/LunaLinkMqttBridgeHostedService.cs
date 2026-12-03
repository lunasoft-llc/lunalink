using Microsoft.Extensions.Hosting;

namespace LunaLink.Bridge.Mqtt;

/// <summary>Starts and stops a <see cref="LunaLinkMqttBridge"/> with the host.</summary>
public sealed class LunaLinkMqttBridgeHostedService : IHostedService
{
    private readonly LunaLinkMqttBridge _bridge;

    public LunaLinkMqttBridgeHostedService(LunaLinkMqttBridge bridge) => _bridge = bridge;

    public Task StartAsync(CancellationToken cancellationToken) => _bridge.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => _bridge.StopAsync(cancellationToken);
}
