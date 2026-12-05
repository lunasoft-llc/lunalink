// LunaLink store-and-forward demo.
//
//   lunalink-demo master   runs a master that counts every batch it receives and prints a loss/duplicate summary
//   lunalink-demo node     runs an edge node that publishes simulated tag values at a fixed rate
//
// Settings come from environment variables (see demo/docker-compose.yml). The demo is meant to run with a
// network fault between the nodes and the master, for example Toxiproxy, as demo/docker-compose.yml does.

using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using LunaLink;
using LunaLink.Demo;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

var role = (args.FirstOrDefault() ?? Settings.Get("DEMO_ROLE", "")).Trim().ToLowerInvariant();
var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
AppDomain.CurrentDomain.ProcessExit += (_, _) => { try { cts.Cancel(); } catch (ObjectDisposedException) { } };

try
{
    return role switch
    {
        "master" => await DemoMaster.RunAsync(cts.Token),
        "node" => await DemoNode.RunAsync(cts.Token),
        _ => Usage()
    };
}
catch (OperationCanceledException)
{
    return 130;
}

static int Usage()
{
    Console.Error.WriteLine("usage: lunalink-demo master|node   (or set DEMO_ROLE)");
    return 2;
}

namespace LunaLink.Demo
{
    /// <summary>Tags published by every demo node. IDs match the Windows Forms examples in lunalink-examples.</summary>
    internal static class DemoTags
    {
        public static readonly Guid TemperatureId = Guid.Parse("a82dfaa9-b4aa-46ad-9b41-91a92f976001");
        public static readonly Guid PressureId = Guid.Parse("a82dfaa9-b4aa-46ad-9b41-91a92f976002");

        /// <summary>Counts batches from 1 to N, so the master can check end to end that every batch arrived once.</summary>
        public static readonly Guid CounterId = Guid.Parse("a82dfaa9-b4aa-46ad-9b41-91a92f976004");

        public const string TemperatureName = "demo.temperature";
        public const string PressureName = "demo.pressure";
        public const string CounterName = "demo.counter";
    }

    internal static class Settings
    {
        public static string Get(string name, string fallback)
        {
            var value = Environment.GetEnvironmentVariable(name);
            return string.IsNullOrWhiteSpace(value) ? fallback : value.Trim();
        }

        public static int GetInt(string name, int fallback) =>
            int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : fallback;

        public static IOptions<LunaLinkOptions> Options(LunaLinkOptions options) => Microsoft.Extensions.Options.Options.Create(options);

        public static string DataDirectory(string name)
        {
            var root = Get("DEMO_DATA_DIR", Path.Combine(Path.GetTempPath(), "lunalink-demo", Guid.NewGuid().ToString("N")));
            var dir = Path.Combine(root, name);
            Directory.CreateDirectory(dir);
            return dir;
        }
    }

    /// <summary>Console output with an elapsed-time prefix. Colors are off when NO_COLOR is set.</summary>
    internal static class Out
    {
        private static readonly DateTime Start = DateTime.UtcNow;
        private static readonly bool Color = Environment.GetEnvironmentVariable("NO_COLOR") is null;
        private static readonly object Gate = new();

        public static string Green(string s) => Color ? $"\u001b[32m{s}\u001b[0m" : s;
        public static string Red(string s) => Color ? $"\u001b[31m{s}\u001b[0m" : s;
        public static string Yellow(string s) => Color ? $"\u001b[33m{s}\u001b[0m" : s;
        public static string Bold(string s) => Color ? $"\u001b[1m{s}\u001b[0m" : s;
        public static string Dim(string s) => Color ? $"\u001b[2m{s}\u001b[0m" : s;

        public static void Line(string text)
        {
            var t = (DateTime.UtcNow - Start).TotalSeconds;
            lock (Gate) Console.WriteLine($"{Dim($"t+{t,5:0.0}s")}  {text}");
        }

        public static void Raw(string text)
        {
            lock (Gate) Console.WriteLine(text);
        }
    }

    /// <summary>A master that checks, per node, that counter values 1..N each reached the application exactly once.</summary>
    internal sealed class DemoMaster : ILunaLinkServerCallback
    {
        private sealed class NodeStats
        {
            public readonly HashSet<long> Sequences = [];
            public readonly HashSet<long> Counters = [];
            public long Batches;
            public long DuplicateSequences;
            public long DuplicateCounters;
            public long Gaps;
            public bool Online;
            public bool SeenOnce;
            public int Outages;
            public bool SaidGoodbye;
        }

        private readonly ConcurrentDictionary<string, NodeStats> _nodes = new();
        private readonly string[] _expectedNodes;
        private readonly int _expectedBatches;
        private readonly TaskCompletionSource _complete = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private long _discardedResends;

        private DemoMaster(string[] expectedNodes, int expectedBatches)
        {
            _expectedNodes = expectedNodes;
            _expectedBatches = expectedBatches;
            foreach (var node in expectedNodes) _nodes[node] = new NodeStats();
        }

        public static async Task<int> RunAsync(CancellationToken ct)
        {
            var expectedNodes = Settings.Get("DEMO_EXPECTED_NODES", "node-1,node-2")
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            var expectedBatches = Settings.GetInt("DEMO_BATCHES", 300);
            var timeout = TimeSpan.FromSeconds(Settings.GetInt("DEMO_TIMEOUT_SECONDS", 120));
            var options = new LunaLinkOptions
            {
                Port = Settings.GetInt("DEMO_PORT", 7788),
                AuthToken = Settings.Get("DEMO_TOKEN", "demo-token"),
                InboxPath = Path.Combine(Settings.DataDirectory("master"), "master-inbox.db")
            };

            var master = new DemoMaster(expectedNodes, expectedBatches);
            using var listener = master.ListenForDiscardedResends();
            var tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
            using var server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Settings.Options(options), tracker, master);
            await server.StartAsync(ct);

            Out.Line(Out.Bold($"master listening on :{options.Port}") +
                     $", waiting for {string.Join(", ", expectedNodes)} ({expectedBatches} batches each)");

            using var progress = new PeriodicTimer(TimeSpan.FromSeconds(Settings.GetInt("DEMO_PROGRESS_SECONDS", 3)));
            var deadline = Task.Delay(timeout, ct);
            var progressLoop = Task.Run(async () =>
            {
                while (await progress.WaitForNextTickAsync(ct) && !master._complete.Task.IsCompleted)
                    master.PrintProgress();
            }, ct);

            var finished = await Task.WhenAny(master._complete.Task, deadline) == master._complete.Task;
            if (finished)
            {
                // Let the last acknowledgements reach the nodes and wait for their Goodbye before stopping.
                var goodbyeDeadline = DateTime.UtcNow.AddSeconds(15);
                while (DateTime.UtcNow < goodbyeDeadline && master._nodes.Values.Any(n => !n.SaidGoodbye))
                    await Task.Delay(200, ct);
            }

            var passed = master.PrintSummary(finished);
            await server.StopAsync(CancellationToken.None);
            return passed ? 0 : 1;
        }

        private MeterListener ListenForDiscardedResends()
        {
            // The master inbox drops a batch whose sequence it already processed; LunaLink counts those on its meter.
            var listener = new MeterListener
            {
                InstrumentPublished = (instrument, l) =>
                {
                    if (instrument.Meter.Name == LunaLinkTelemetry.Name && instrument.Name == "lunalink.master.duplicates")
                        l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref _discardedResends, value));
            listener.Start();
            return listener;
        }

        private NodeStats Stats(string nodeId) => _nodes.GetOrAdd(nodeId, _ => new NodeStats());

        public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
        {
            // Called on every Hello and heartbeat: report only the transition to online.
            var s = Stats(nodeId);
            lock (s)
            {
                if (s.Online) return Task.CompletedTask;
                s.Online = true;
                if (!s.SeenOnce)
                {
                    s.SeenOnce = true;
                    Out.Line($"{Out.Green(nodeId + " connected")}");
                }
                else
                {
                    Out.Line($"{Out.Green(nodeId + " reconnected")}, replaying its outbox");
                }
            }
            return Task.CompletedTask;
        }

        public Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
        {
            var s = Stats(nodeId);
            lock (s)
            {
                s.Online = false;
                if (reason == LunaLinkDisconnectReason.Goodbye)
                {
                    s.SaidGoodbye = true;
                    Out.Line($"{nodeId} finished and said Goodbye");
                }
                else
                {
                    s.Outages++;
                    Out.Line(Out.Red($"{nodeId} disconnected ({reason})"));
                }
            }
            return Task.CompletedTask;
        }

        public Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
        {
            var s = Stats(nodeId);
            lock (s)
            {
                s.Batches++;
                if (!s.Sequences.Add(nodeSequence)) s.DuplicateSequences++;
                foreach (var p in points)
                {
                    if (p.TagId != DemoTags.CounterId || p.Value is null) continue;
                    if (!s.Counters.Add(Convert.ToInt64(p.Value))) s.DuplicateCounters++;
                }
            }
            if (_expectedNodes.All(n => Complete(Stats(n)))) _complete.TrySetResult();
            return Task.CompletedTask;
        }

        public Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct)
        {
            var s = Stats(nodeId);
            lock (s) s.Gaps++;
            return Task.CompletedTask;
        }

        public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
            Task.FromResult(new List<LunaLinkTagSnapshot>());

        private bool Complete(NodeStats s)
        {
            lock (s) return Enumerable.Range(1, _expectedBatches).All(i => s.Counters.Contains(i));
        }

        private long Missing(NodeStats s)
        {
            lock (s) return Enumerable.Range(1, _expectedBatches).Count(i => !s.Counters.Contains(i));
        }

        private void PrintProgress()
        {
            var parts = _expectedNodes.Select(n =>
            {
                var s = Stats(n);
                lock (s) return $"{n} {s.Counters.Count,4}/{_expectedBatches}";
            });
            Out.Line($"received   {string.Join("   ", parts)}");
        }

        private bool PrintSummary(bool finished)
        {
            long totalLost = 0, totalDuplicated = 0, totalReceived = 0;
            var rows = new List<string>();
            foreach (var n in _expectedNodes)
            {
                var s = Stats(n);
                long lost, dup, received;
                int outages;
                lock (s)
                {
                    lost = Missing(s);
                    dup = Math.Max(s.DuplicateSequences, s.DuplicateCounters);
                    received = s.Counters.Count(c => c >= 1 && c <= _expectedBatches);
                    outages = s.Outages;
                }
                totalLost += lost;
                totalDuplicated += dup;
                totalReceived += received;
                rows.Add($"  {n,-8} {_expectedBatches,6} {received,10} {Paint(lost, 6)} {Paint(dup, 11)} {outages,9}");
            }

            var passed = finished && totalLost == 0 && totalDuplicated == 0;
            var rule = new string('=', 66);
            Out.Raw("");
            Out.Raw(Out.Bold(rule));
            Out.Raw(Out.Bold("  LunaLink demo summary (what the master application received)"));
            Out.Raw(Out.Bold(rule));
            Out.Raw($"  {"node",-8} {"sent",6} {"received",10} {"lost",6} {"duplicates",11} {"outages",9}");
            foreach (var row in rows) Out.Raw(row);
            Out.Raw("");
            Out.Raw($"  Resent after reconnecting and dropped by sequence number: {Interlocked.Read(ref _discardedResends)}");
            Out.Raw(passed
                ? Out.Green(Out.Bold($"  RESULT: 0 lost, 0 duplicates. {totalReceived} of {totalReceived} batches processed exactly once."))
                : Out.Red(Out.Bold(finished
                    ? $"  RESULT: {totalLost} lost, {totalDuplicated} duplicates."
                    : $"  RESULT: timed out with {totalLost} batches missing.")));
            Out.Raw(Out.Bold(rule));
            return passed;

            static string Paint(long v, int width) => v == 0 ? Out.Green(v.ToString().PadLeft(width)) : Out.Red(v.ToString().PadLeft(width));
        }
    }

    /// <summary>An edge node that publishes temperature, pressure and a batch counter at a fixed rate.</summary>
    internal sealed class DemoNode : ILunaLinkClientCallback
    {
        private readonly ConcurrentDictionary<Guid, LunaLinkTagSnapshot> _values = new();

        public static async Task<int> RunAsync(CancellationToken ct)
        {
            var nodeId = Settings.Get("DEMO_NODE_ID", "node-1");
            var batches = Settings.GetInt("DEMO_BATCHES", 300);
            var rate = Math.Max(1, Settings.GetInt("DEMO_RATE", 25));
            var timeout = TimeSpan.FromSeconds(Settings.GetInt("DEMO_TIMEOUT_SECONDS", 120));
            var dir = Settings.DataDirectory(nodeId);
            var options = new LunaLinkOptions
            {
                MasterHost = Settings.Get("DEMO_MASTER_HOST", "127.0.0.1"),
                Port = Settings.GetInt("DEMO_MASTER_PORT", 7788),
                NodeId = nodeId,
                NodeName = nodeId,
                AuthToken = Settings.Get("DEMO_TOKEN", "demo-token"),
                ReconnectDelaySeconds = 1,
                MaxRetryDelaySeconds = 1,
                AckTimeoutSeconds = 2,
                CommandStatePath = Path.Combine(dir, "commands.db"),
                // Replay every buffered batch instead of collapsing a large backlog into a full-state resync.
                OutboxReplayCollapseThreshold = 0
            };

            var opts = Settings.Options(options);
            var node = new DemoNode();
            await using var outbox = new LunaLinkOutbox(opts, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
            await outbox.InitializeAsync(ct);
            using var client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance, opts, node, outbox);
            await client.StartAsync(ct);
            Out.Line($"{Out.Bold(nodeId)} publishing {batches} batches at {rate}/s to {options.MasterHost}:{options.Port}");

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout);
            var published = 0;
            var status = Task.Run(() => StatusLoopAsync(client, outbox, () => Volatile.Read(ref published), batches, timeoutCts.Token));

            var random = new Random(nodeId.GetHashCode());
            using (var timer = new PeriodicTimer(TimeSpan.FromSeconds(1.0 / rate)))
            {
                for (var i = 1; i <= batches; i++)
                {
                    await timer.WaitForNextTickAsync(timeoutCts.Token);
                    // Same simulated process as the lunalink-examples node: temperature near a setpoint, pressure 2-3 bar.
                    var now = DateTimeOffset.UtcNow;
                    var temperature = 24 + (random.NextDouble() - 0.5) * 1.6;
                    var pressure = 2 + random.NextDouble();
                    node.Set(DemoTags.TemperatureId, DemoTags.TemperatureName, temperature, LunaLinkDataType.Float64, now);
                    node.Set(DemoTags.PressureId, DemoTags.PressureName, pressure, LunaLinkDataType.Float64, now);
                    node.Set(DemoTags.CounterId, DemoTags.CounterName, i, LunaLinkDataType.Int32, now);
                    await client.SendTagDeltaAsync(
                    [
                        (DemoTags.TemperatureId, DemoTags.TemperatureName, temperature, LunaLinkQuality.Good, now, LunaLinkDataType.Float64),
                        (DemoTags.PressureId, DemoTags.PressureName, pressure, LunaLinkQuality.Good, now, LunaLinkDataType.Float64),
                        (DemoTags.CounterId, DemoTags.CounterName, i, LunaLinkQuality.Good, now, LunaLinkDataType.Int32)
                    ], timeoutCts.Token);
                    Volatile.Write(ref published, i);
                }
            }

            // Every batch is in the outbox now. Wait until the master has acknowledged all of them.
            var ok = true;
            try
            {
                while (!(client.IsRegistered && (await outbox.GetStatsAsync(timeoutCts.Token)).PendingBatches == 0))
                    await Task.Delay(100, timeoutCts.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                ok = false;
            }

            timeoutCts.Cancel();
            try { await status; } catch (OperationCanceledException) { }
            var left = (await outbox.GetStatsAsync(CancellationToken.None)).PendingBatches;
            Out.Line(ok
                ? Out.Green($"done       published {batches}/{batches}   outbox 0   every batch acknowledged by the master")
                : Out.Red($"timed out  {left} batches still in the outbox"));
            await client.StopAsync(CancellationToken.None);
            return ok ? 0 : 1;
        }

        private static async Task StatusLoopAsync(LunaLinkClient client, LunaLinkOutbox outbox, Func<int> published, int total,
            CancellationToken ct)
        {
            bool? wasUp = null;
            var everUp = false;
            long peak = 0;
            var lastPrint = DateTime.MinValue;
            var interval = TimeSpan.FromSeconds(Settings.GetInt("DEMO_PROGRESS_SECONDS", 2));
            while (!ct.IsCancellationRequested)
            {
                await Task.Delay(100, ct);
                var up = client.IsRegistered;
                var pending = (await outbox.GetStatsAsync(ct)).PendingBatches;
                if (!up && everUp) peak = Math.Max(peak, pending);
                var changed = wasUp != up;
                if (!changed && DateTime.UtcNow - lastPrint < interval) continue;

                var counts = $"published {published(),3}/{total}   outbox {pending,4}";
                if (up && changed && everUp)
                {
                    Out.Line($"{Out.Green("link UP")}    {counts}   reconnected, replaying a backlog of ~{peak} batches");
                    peak = 0;
                }
                else if (up)
                    Out.Line($"{Out.Green("link UP")}    {counts}");
                else if (!everUp)
                    Out.Line($"{Out.Yellow("connecting")} {counts}");
                else
                    Out.Line($"{Out.Red("link DOWN")}  {counts}   {Out.Yellow("buffering batches in the SQLite outbox")}");
                wasUp = up;
                everUp |= up;
                lastPrint = DateTime.UtcNow;
            }
        }

        private void Set(Guid id, string name, object value, LunaLinkDataType type, DateTimeOffset now) =>
            _values[id] = new LunaLinkTagSnapshot
            {
                TagId = id, TagName = name, Value = value, Quality = LunaLinkQuality.Good, Timestamp = now, DataType = type
            };

        public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
        {
            var wanted = tagIds?.ToHashSet();
            return Task.FromResult(_values.Values.Where(v => wanted is null || wanted.Contains(v.TagId)).ToList());
        }

        public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
            DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;

        public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct) => Task.FromResult(false);

        public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);
    }
}
