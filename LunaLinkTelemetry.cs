using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace LunaLink;

/// <summary>
/// Metrics and traces. Meter and ActivitySource are both named <c>LunaLink</c>, so OpenTelemetry picks them up with
/// <c>AddMeter("LunaLink")</c> and <c>AddSource("LunaLink")</c>.
/// </summary>
public static class LunaLinkTelemetry
{
    public const string Name = "LunaLink";

    public static readonly ActivitySource ActivitySource = new(Name, typeof(LunaLinkTelemetry).Assembly.GetName().Version?.ToString());
    public static readonly Meter Meter = new(Name, typeof(LunaLinkTelemetry).Assembly.GetName().Version?.ToString());

    // Master
    internal static readonly Counter<long> BatchesProcessed = Meter.CreateCounter<long>("lunalink.master.batches", "{batch}", "TagDelta batches processed by the master.");
    internal static readonly Counter<long> ValuesProcessed = Meter.CreateCounter<long>("lunalink.master.values", "{value}", "Tag values processed by the master.");
    internal static readonly Counter<long> Gaps = Meter.CreateCounter<long>("lunalink.master.gaps", "{gap}", "Sequence gaps detected by the master.");
    internal static readonly Counter<long> Duplicates = Meter.CreateCounter<long>("lunalink.master.duplicates", "{batch}", "Duplicate batches discarded by the master.");
    internal static readonly Counter<long> ResyncsAccepted = Meter.CreateCounter<long>("lunalink.master.resyncs", "{resync}", "Full-state resync baselines accepted by the master.");
    internal static readonly Counter<long> Disconnects = Meter.CreateCounter<long>("lunalink.master.disconnects", "{session}", "Node sessions ended, by reason.");
    internal static readonly Counter<long> HelloRejected = Meter.CreateCounter<long>("lunalink.master.hello_rejected", "{hello}", "Rejected Hello attempts, by reason.");
    internal static readonly Counter<long> WriteResults = Meter.CreateCounter<long>("lunalink.master.writes", "{write}", "Write commands by result status.");
    internal static readonly Counter<long> ForwardDrops = Meter.CreateCounter<long>("lunalink.master.forward_drops", "{value}", "Forwarded values dropped because the subscriber was not reading.");
    internal static readonly Counter<long> Events = Meter.CreateCounter<long>("lunalink.master.events", "{event}", "Events delivered to the master application.");

    // Node
    internal static readonly Histogram<double> AckLatency = Meter.CreateHistogram<double>("lunalink.node.ack_latency", "ms", "Time from sending a batch to its TagDeltaAck.");
    internal static readonly Counter<long> Reconnects = Meter.CreateCounter<long>("lunalink.node.reconnects", "{connection}", "Node reconnections to the master.");
    internal static readonly Counter<long> ResyncsSent = Meter.CreateCounter<long>("lunalink.node.resyncs", "{resync}", "Full-state resync baselines sent by the node.");
    internal static readonly Counter<long> BatchesAcked = Meter.CreateCounter<long>("lunalink.node.batches_acked", "{batch}", "Outbox batches acknowledged by the master.");

    private static readonly object Gate = new();
    private static readonly List<WeakReference<LunaLinkNodeTracker>> Trackers = [];
    private static readonly List<WeakReference<LunaLinkClient>> Clients = [];

    static LunaLinkTelemetry()
    {
        Meter.CreateObservableGauge("lunalink.master.nodes_connected", () => Observe(Trackers, t => (long)t.GetAllNodes().Count),
            "{node}", "Nodes with an established session.");
        Meter.CreateObservableGauge("lunalink.node.outbox_batches", () => Observe(Clients, c => c.LastOutboxStats.PendingBatches),
            "{batch}", "Batches waiting in the node outbox.");
        Meter.CreateObservableGauge("lunalink.node.outbox_bytes", () => Observe(Clients, c => c.LastOutboxStats.PendingBytes),
            "By", "Bytes waiting in the node outbox.");
        Meter.CreateObservableGauge("lunalink.node.outbox_oldest_age", () => ObserveDouble(Clients, c => c.LastOutboxStats.OldestAgeSeconds),
            "s", "Age of the oldest unacknowledged batch.");
        Meter.CreateObservableGauge("lunalink.node.history_backfill_remaining", () => Observe(Clients, c => c.HistoryRemainingSamples),
            "{sample}", "Historian samples still to be sent (backfill lag).");
        Meter.CreateObservableGauge("lunalink.node.connected", () => Observe(Clients, c => c.IsConnected ? 1L : 0L),
            "{connection}", "1 while the node has an established session.");
    }

    internal static void Register(LunaLinkNodeTracker tracker) { lock (Gate) Trackers.Add(new(tracker)); }
    internal static void Register(LunaLinkClient client) { lock (Gate) Clients.Add(new(client)); }

    private static IEnumerable<Measurement<long>> Observe<T>(List<WeakReference<T>> list, Func<T, long> read) where T : class
    {
        List<T> targets;
        lock (Gate)
        {
            list.RemoveAll(w => !w.TryGetTarget(out _));
            targets = list.Select(w => w.TryGetTarget(out var t) ? t : null).OfType<T>().ToList();
        }
        return targets.Select(t => new Measurement<long>(read(t)));
    }

    private static IEnumerable<Measurement<double>> ObserveDouble<T>(List<WeakReference<T>> list, Func<T, double> read) where T : class
    {
        List<T> targets;
        lock (Gate) targets = list.Select(w => w.TryGetTarget(out var t) ? t : null).OfType<T>().ToList();
        return targets.Select(t => new Measurement<double>(read(t)));
    }
}
