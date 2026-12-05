// lunalink-bench: load test for the LunaLink .NET master and node.
//
// Runs a real LunaLinkServer and real LunaLinkClient instances in one process over loopback TCP and measures:
//   throughput  tag values per second processed by the master callback, with nodes publishing as fast as they can
//   latency     end-to-end latency (SendTagDeltaAsync to ProcessBatchAsync) at a fixed publish rate, p50/p95/p99/max
//   drain       how fast a node replays an outbox that filled up while the master was down
//
// Usage: dotnet run -c Release --project tools/LunaLink.Benchmarks -- [all|throughput|latency|drain] [options]
// Options: --nodes N, --tags N (values per batch), --seconds N, --rate N (latency batches/s), --batches N (drain)

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using LunaLink;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

var scenario = args.FirstOrDefault(a => !a.StartsWith("--")) ?? "all";
int Arg(string name, int fallback)
{
    var i = Array.IndexOf(args, "--" + name);
    return i >= 0 && i + 1 < args.Length && int.TryParse(args[i + 1], out var v) ? v : fallback;
}

var nodes = Arg("nodes", 4);
var tags = Arg("tags", 10);
var seconds = Arg("seconds", 20);
var rate = Arg("rate", 100);
var drainBatches = Arg("batches", 20_000);

Bench.PrintEnvironment();
if (scenario is "all" or "throughput") await Bench.ThroughputAsync(nodes, tags, seconds);
if (scenario is "all" or "latency") await Bench.LatencyAsync(tags, rate, seconds);
if (scenario is "all" or "drain") await Bench.DrainAsync(tags, drainBatches);
return 0;

internal static class Bench
{
    private const string Token = "bench-token";
    private static readonly Guid StampTag = Guid.Parse("6f1d8a52-0000-4000-8000-000000000001");

    public static void PrintEnvironment()
    {
        Console.WriteLine("## Environment");
        Console.WriteLine();
        Console.WriteLine($"- CPU: {CpuName()} ({Environment.ProcessorCount} logical processors)");
        Console.WriteLine($"- OS: {RuntimeInformation.OSDescription} ({RuntimeInformation.OSArchitecture})");
        Console.WriteLine($"- Runtime: {RuntimeInformation.FrameworkDescription}, server GC");
        Console.WriteLine($"- LunaLink: {typeof(LunaLinkServer).Assembly.GetName().Version}");
        Console.WriteLine($"- Date: {DateTime.UtcNow:yyyy-MM-dd}");
        Console.WriteLine();
    }

    // ---------------------------------------------------------------- throughput

    public static async Task ThroughputAsync(int nodeCount, int tagsPerBatch, int seconds)
    {
        Console.WriteLine($"## Throughput: {nodeCount} nodes, {tagsPerBatch} values per batch, {seconds} s measured after 3 s warm-up");
        var callback = new CountingMaster();
        await using var master = await Master.StartAsync(callback);
        var clients = new List<Node>();
        for (var i = 0; i < nodeCount; i++) clients.Add(await Node.StartAsync(master.Port, $"bench-{i}", waitRegistered: true));

        using var stop = new CancellationTokenSource();
        var publishers = clients.Select(c => Task.Run(() => PublishFlatOutAsync(c, tagsPerBatch, stop.Token))).ToList();

        await Task.Delay(3000);
        var (b0, v0) = callback.Read();
        var sw = Stopwatch.StartNew();
        await Task.Delay(TimeSpan.FromSeconds(seconds));
        var (b1, v1) = callback.Read();
        var elapsed = sw.Elapsed.TotalSeconds;
        stop.Cancel();
        await Task.WhenAll(publishers.Select(p => p.ContinueWith(_ => { })));
        foreach (var c in clients) await c.DisposeAsync();

        Console.WriteLine();
        Console.WriteLine("| Batches/s | Values/s |");
        Console.WriteLine("|---:|---:|");
        Console.WriteLine($"| {(b1 - b0) / elapsed:N0} | {(v1 - v0) / elapsed:N0} |");
        Console.WriteLine();
    }

    private static async Task PublishFlatOutAsync(Node node, int tagsPerBatch, CancellationToken ct)
    {
        var ids = Enumerable.Range(0, tagsPerBatch).Select(_ => Guid.NewGuid()).ToArray();
        var names = ids.Select((_, i) => $"bench.tag{i}").ToArray();
        long n = 0;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                // Keep the backlog bounded so the run measures delivery, not only how fast SQLite accepts inserts.
                if (++n % 64 == 0)
                    while ((await node.Outbox.GetStatsAsync(ct)).PendingBatches > 2_000) await Task.Delay(5, ct);
                var now = DateTimeOffset.UtcNow;
                await node.Client.SendTagDeltaAsync(ids.Select((id, i) =>
                    (id, (string?)names[i], (object?)(double)n, LunaLinkQuality.Good, now, LunaLinkDataType.Float64)), ct);
            }
        }
        catch (OperationCanceledException) { }
    }

    // ---------------------------------------------------------------- latency

    public static async Task LatencyAsync(int tagsPerBatch, int batchesPerSecond, int seconds)
    {
        Console.WriteLine($"## End-to-end latency: 1 node, {batchesPerSecond} batches/s, {tagsPerBatch} values per batch, {seconds} s");
        var callback = new CountingMaster { RecordLatency = true };
        await using var master = await Master.StartAsync(callback);
        await using var node = await Node.StartAsync(master.Port, "bench-latency", waitRegistered: true);

        var ids = Enumerable.Range(0, tagsPerBatch - 1).Select(_ => Guid.NewGuid()).ToArray();
        var total = batchesPerSecond * seconds;
        var warmup = batchesPerSecond * 2;
        using (var timer = new PeriodicTimer(TimeSpan.FromSeconds(1.0 / batchesPerSecond)))
        {
            for (var i = 0; i < warmup + total; i++)
            {
                await timer.WaitForNextTickAsync();
                var now = DateTimeOffset.UtcNow;
                var values = ids.Select(id => (id, (string?)null, (object?)(double)i, LunaLinkQuality.Good, now, LunaLinkDataType.Float64));
                // Warm-up batches carry no timestamp, so only measured batches are counted.
                if (i >= warmup)
                    values = values.Append((StampTag, null, (double)Stopwatch.GetTimestamp(), LunaLinkQuality.Good, now, LunaLinkDataType.Float64));
                await node.Client.SendTagDeltaAsync(values);
            }
        }
        await WaitUntilAsync(() => callback.LatencyCount >= total, TimeSpan.FromSeconds(30));

        var ms = callback.Latencies();
        Console.WriteLine();
        Console.WriteLine("| Samples | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) |");
        Console.WriteLine("|---:|---:|---:|---:|---:|");
        Console.WriteLine($"| {ms.Length:N0} | {Pct(ms, 50):F2} | {Pct(ms, 95):F2} | {Pct(ms, 99):F2} | {ms[^1]:F2} |");
        Console.WriteLine();
    }

    // ---------------------------------------------------------------- drain

    public static async Task DrainAsync(int tagsPerBatch, int batches)
    {
        Console.WriteLine($"## Outbox drain: 1 node, {batches:N0} batches of {tagsPerBatch} values buffered while the master is down");
        var port = FreePort();
        var dir = NewDir();
        await using var node = await Node.StartAsync(port, "bench-drain", waitRegistered: false, dir: dir);

        var ids = Enumerable.Range(0, tagsPerBatch).Select(_ => Guid.NewGuid()).ToArray();
        var fill = Stopwatch.StartNew();
        for (var i = 0; i < batches; i++)
        {
            var now = DateTimeOffset.UtcNow;
            await node.Client.SendTagDeltaAsync(ids.Select(id =>
                (id, (string?)null, (object?)(double)i, LunaLinkQuality.Good, now, LunaLinkDataType.Float64)));
        }
        var fillSeconds = fill.Elapsed.TotalSeconds;
        var stats = await node.Outbox.GetStatsAsync();

        var callback = new CountingMaster();
        await using var master = await Master.StartAsync(callback, port);
        await WaitUntilAsync(() => callback.FirstBatchAt is not null, TimeSpan.FromSeconds(30));
        await WaitUntilAsync(() => callback.Read().Batches >= batches, TimeSpan.FromMinutes(10));
        var drainSeconds = (callback.LastBatchAt!.Value - callback.FirstBatchAt!.Value).TotalSeconds;
        await WaitUntilAsync(() => node.Outbox.GetStatsAsync().GetAwaiter().GetResult().PendingBatches == 0, TimeSpan.FromSeconds(30));

        Console.WriteLine();
        Console.WriteLine("| Phase | Batches | Seconds | Batches/s | Values/s |");
        Console.WriteLine("|---|---:|---:|---:|---:|");
        Console.WriteLine($"| Buffer while offline (SQLite insert) | {batches:N0} | {fillSeconds:F1} | {batches / fillSeconds:N0} | {batches * tagsPerBatch / fillSeconds:N0} |");
        Console.WriteLine($"| Replay after reconnect (first to last batch at the master) | {batches:N0} | {drainSeconds:F1} | {batches / drainSeconds:N0} | {batches * tagsPerBatch / drainSeconds:N0} |");
        Console.WriteLine();
        Console.WriteLine($"Outbox size at reconnect: {stats.PendingBatches:N0} batches, {stats.PendingBytes / 1024.0 / 1024.0:F1} MiB. Duplicates at the master callback: {callback.DuplicateSequences}.");
        Console.WriteLine();
    }

    // ---------------------------------------------------------------- helpers

    private static double Pct(double[] sorted, double p) =>
        sorted.Length == 0 ? double.NaN : sorted[Math.Clamp((int)Math.Ceiling(p / 100 * sorted.Length) - 1, 0, sorted.Length - 1)];

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("benchmark condition not reached");
            await Task.Delay(20);
        }
    }

    internal static int FreePort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return port;
    }

    internal static string NewDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lunalink-bench", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static string CpuName()
    {
        try
        {
            if (OperatingSystem.IsWindows())
                return (Microsoft.Win32.Registry.GetValue(@"HKEY_LOCAL_MACHINE\HARDWARE\DESCRIPTION\System\CentralProcessor\0",
                    "ProcessorNameString", null) as string)?.Trim() ?? "unknown";
            if (OperatingSystem.IsLinux())
                return File.ReadLines("/proc/cpuinfo").FirstOrDefault(l => l.StartsWith("model name"))?.Split(':', 2)[1].Trim() ?? "unknown";
        }
        catch { }
        return "unknown";
    }

    private sealed class CountingMaster : ILunaLinkServerCallback
    {
        private long _batches, _values;
        private readonly ConcurrentQueue<double> _latencies = new();
        private readonly ConcurrentDictionary<(string, long), byte> _seen = new();
        public bool RecordLatency { get; init; }
        public DateTime? FirstBatchAt { get; private set; }
        public DateTime? LastBatchAt { get; private set; }
        public long DuplicateSequences;
        public int LatencyCount => _latencies.Count;

        public (long Batches, long Values) Read() => (Interlocked.Read(ref _batches), Interlocked.Read(ref _values));
        public double[] Latencies() => _latencies.Order().ToArray();

        public Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
        {
            var now = DateTime.UtcNow;
            FirstBatchAt ??= now;
            LastBatchAt = now;
            if (!_seen.TryAdd((nodeId, nodeSequence), 0)) Interlocked.Increment(ref DuplicateSequences);
            Interlocked.Add(ref _values, points.Count);
            Interlocked.Increment(ref _batches);
            if (RecordLatency)
            {
                foreach (var p in points)
                    if (p.TagId == StampTag && p.Value is double stamp)
                        _latencies.Enqueue(Stopwatch.GetElapsedTime((long)stamp).TotalMilliseconds);
            }
            return Task.CompletedTask;
        }

        public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) => Task.CompletedTask;
        public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
            Task.FromResult(new List<LunaLinkTagSnapshot>());
    }

    private sealed class Master : IAsyncDisposable
    {
        private readonly LunaLinkServer _server;
        public int Port { get; }

        private Master(LunaLinkServer server, int port) { _server = server; Port = port; }

        public static async Task<Master> StartAsync(ILunaLinkServerCallback callback, int? port = null)
        {
            var options = new LunaLinkOptions
            {
                Port = port ?? FreePort(),
                AuthToken = Token,
                InboxPath = Path.Combine(NewDir(), "master-inbox.db")
            };
            var server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Options.Create(options),
                new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance), callback);
            await server.StartAsync(CancellationToken.None);
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (!server.IsListening && DateTime.UtcNow < deadline) await Task.Delay(10);
            return new Master(server, options.Port);
        }

        public async ValueTask DisposeAsync()
        {
            try { await _server.StopAsync(CancellationToken.None); } catch { }
            _server.Dispose();
        }
    }

    private sealed class Node : IAsyncDisposable
    {
        public LunaLinkClient Client { get; }
        public LunaLinkOutbox Outbox { get; }

        private Node(LunaLinkClient client, LunaLinkOutbox outbox) { Client = client; Outbox = outbox; }

        public static async Task<Node> StartAsync(int port, string nodeId, bool waitRegistered, string? dir = null)
        {
            dir ??= NewDir();
            var options = Options.Create(new LunaLinkOptions
            {
                MasterHost = "127.0.0.1",
                Port = port,
                NodeId = nodeId,
                AuthToken = Token,
                ReconnectDelaySeconds = 1,
                MaxRetryDelaySeconds = 1,
                CommandStatePath = Path.Combine(dir, "commands.db"),
                OutboxReplayCollapseThreshold = 0
            });
            var outbox = new LunaLinkOutbox(options, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
            await outbox.InitializeAsync();
            var client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance, options, new SilentNode(), outbox);
            await client.StartAsync(CancellationToken.None);
            if (waitRegistered) await WaitUntilAsync(() => client.IsRegistered, TimeSpan.FromSeconds(15));
            return new Node(client, outbox);
        }

        public async ValueTask DisposeAsync()
        {
            try { await Client.StopAsync(CancellationToken.None); } catch { }
            Client.Dispose();
            await Outbox.DisposeAsync();
        }
    }

    private sealed class SilentNode : ILunaLinkClientCallback
    {
        public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
            Task.FromResult(new List<LunaLinkTagSnapshot>());
        public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
            DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;
        public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct) => Task.FromResult(false);
        public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);
    }
}
