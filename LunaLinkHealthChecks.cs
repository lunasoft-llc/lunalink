using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace LunaLink;

/// <summary>
/// Master health: healthy while the server listens and its inbox can be written.
/// Register with <c>services.AddHealthChecks().AddCheck&lt;LunaLinkServerHealthCheck&gt;("lunalink-master")</c>.
/// </summary>
public sealed class LunaLinkServerHealthCheck(LunaLinkServer server, LunaLinkNodeTracker tracker) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var data = new Dictionary<string, object>
        {
            ["listening"] = server.IsListening,
            ["nodes_connected"] = tracker.GetAllNodes().Count
        };
        if (!server.IsListening)
            return HealthCheckResult.Unhealthy("LunaLink master is not listening.", data: data);
        if (!await server.ProbeInboxAsync(cancellationToken))
            return HealthCheckResult.Unhealthy("LunaLink inbox is not writable.", data: data);
        return HealthCheckResult.Healthy("LunaLink master is listening and its inbox is writable.", data);
    }
}

/// <summary>
/// Node health: healthy while connected and the outbox is below <see cref="LunaLinkOptions.HealthOutboxBatchThreshold"/>;
/// degraded when the outbox is above it; unhealthy when not connected to any master.
/// </summary>
public sealed class LunaLinkClientHealthCheck(LunaLinkClient client, LunaLinkOutbox outbox, IOptions<LunaLinkOptions> options) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var stats = await outbox.GetStatsAsync(cancellationToken);
        var data = new Dictionary<string, object>
        {
            ["connected"] = client.IsRegistered,
            ["master"] = client.CurrentMasterEndpoint ?? "",
            ["outbox_batches"] = stats.PendingBatches,
            ["outbox_oldest_age_seconds"] = stats.OldestAgeSeconds
        };
        if (!client.IsRegistered)
            return HealthCheckResult.Unhealthy("LunaLink node is not connected to a master.", data: data);
        if (stats.PendingBatches > options.Value.HealthOutboxBatchThreshold)
            return HealthCheckResult.Degraded($"LunaLink outbox holds {stats.PendingBatches} batches.", data: data);
        return HealthCheckResult.Healthy("LunaLink node is connected.", data);
    }
}
