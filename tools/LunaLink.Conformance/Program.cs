using LunaLink;
using LunaLink.Conformance;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

// lunalink-conformance: checks a master or a node against protocol revision 2.0 and prints a pass/fail report.
var arguments = args.ToList();
string? Arg(string name, string? fallback = null)
{
    var i = arguments.IndexOf(name);
    return i >= 0 && i + 1 < arguments.Count ? arguments[i + 1] : fallback;
}

if (arguments.Count == 0 || arguments[0] is "-h" or "--help")
{
    Console.WriteLine("""
        LunaLink conformance tool (protocol revision 2.0)

        Test a master (the tool acts as a node):
          lunalink-conformance master --host <host> --port <port> [--token <token>] [--report <file.json>]

        Test a node (the tool acts as a master; start the node pointed at this port):
          lunalink-conformance node --port <port> [--token <token>] [--timeout <seconds>] [--report <file.json>]

        Run both suites against the .NET reference implementation:
          lunalink-conformance self-test [--report <file.json>]

        Exit code: 0 when every check passed or was skipped, 1 when any check failed.
        """);
    return 2;
}

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
var token = Arg("--token");
var reportPath = Arg("--report");

switch (arguments[0])
{
    case "master":
    {
        var host = Arg("--host", "127.0.0.1")!;
        var port = int.Parse(Arg("--port", "7788")!);
        var report = new Report("master", $"{host}:{port}");
        await new MasterSuite(host, port, token, report).RunAsync(cts.Token);
        return await FinishAsync(report);
    }
    case "node":
    {
        var port = int.Parse(Arg("--port", "7788")!);
        var timeout = TimeSpan.FromSeconds(int.Parse(Arg("--timeout", "60")!));
        var report = new Report("node", $"node connecting to port {port}");
        await new NodeSuite(port, token, timeout, report).RunAsync(cts.Token);
        return await FinishAsync(report);
    }
    case "self-test":
        return await SelfTestAsync(cts.Token);
    default:
        Console.Error.WriteLine($"Unknown mode '{arguments[0]}'. Use master, node or self-test.");
        return 2;
}

async Task<int> FinishAsync(Report report)
{
    report.PrintSummary();
    if (reportPath != null) await report.WriteJsonAsync(reportPath);
    return report.Passed ? 0 : 1;
}

async Task<int> SelfTestAsync(CancellationToken ct)
{
    var dir = Path.Combine(Path.GetTempPath(), "lunalink-conformance", Guid.NewGuid().ToString("N"));
    Directory.CreateDirectory(dir);

    // 1. The reference master under the master suite.
    var masterPort = FreePort();
    var masterOptions = new LunaLinkOptions { Port = masterPort, AuthToken = "conformance", InboxPath = Path.Combine(dir, "inbox.db"), HandshakeTimeoutSeconds = 3 };
    var tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);
    var server = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Options.Create(masterOptions), tracker, new ReferenceMasterCallback());
    await server.StartAsync(ct);
    var masterReport = new Report("master", $".NET reference master 127.0.0.1:{masterPort}");
    try
    {
        while (!server.IsListening) await Task.Delay(50, ct);
        await new MasterSuite("127.0.0.1", masterPort, "conformance", masterReport).RunAsync(ct);
    }
    finally { await server.StopAsync(CancellationToken.None); }
    masterReport.PrintSummary();

    // 2. The reference node under the node suite.
    var nodePort = FreePort();
    var nodeReport = new Report("node", ".NET reference node");
    var nodeOptions = new LunaLinkOptions
    {
        MasterHost = "127.0.0.1", Port = nodePort, NodeId = "reference-node", NodeName = "reference-node", AuthToken = "conformance",
        ReconnectDelaySeconds = 1, MaxRetryDelaySeconds = 1, AckTimeoutSeconds = 30, DeliveryWindow = 4,
        CommandStatePath = Path.Combine(dir, "commands.db")
    };
    var options = Options.Create(nodeOptions);
    await using var outbox = new LunaLinkOutbox(options, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
    using var client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance, options, new ReferenceNodeCallback(), outbox);
    var suite = new NodeSuite(nodePort, "conformance", TimeSpan.FromSeconds(30), nodeReport);
    var suiteTask = suite.RunAsync(ct);
    await client.StartAsync(ct);
    using var publish = CancellationTokenSource.CreateLinkedTokenSource(ct);
    var publisher = Task.Run(async () =>
    {
        var tag = Guid.NewGuid();
        for (var i = 0; !publish.IsCancellationRequested; i++)
        {
            try { await client.SendTagDeltaAsync([(tag, "Self/Counter", (object?)i, LunaLinkQuality.Good, DateTimeOffset.UtcNow, LunaLinkDataType.Int32)]); }
            catch { }
            await Task.Delay(300, publish.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    });
    await suiteTask;
    publish.Cancel();
    await publisher;
    await client.StopAsync(CancellationToken.None);
    nodeReport.PrintSummary();

    var all = new Report("self-test", ".NET reference implementation");
    foreach (var r in masterReport.Results.Concat(nodeReport.Results))
        await all.RunAsync(r.Id, r.Section, r.Title, () => Task.FromResult((r.Outcome, r.Detail)));
    if (reportPath != null) await all.WriteJsonAsync(reportPath);
    return masterReport.Passed && nodeReport.Passed ? 0 : 1;
}

static int FreePort()
{
    var l = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
    l.Start();
    var port = ((System.Net.IPEndPoint)l.LocalEndpoint).Port;
    l.Stop();
    return port;
}

internal sealed class ReferenceMasterCallback : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct) => Task.CompletedTask;
    public Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct) => Task.CompletedTask;
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());
}

internal sealed class ReferenceNodeCallback : ILunaLinkClientCallback
{
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());
    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType) => Task.CompletedTask;
    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct) => Task.FromResult(false);
    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);
    public Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) => Task.FromResult(new LunaLinkInventory([],
        [new LunaLinkTagInventory(Guid.NewGuid().ToString(), "Counter", "Self-test counter", "", null, 1, "Int32", 0) { Path = "Self/Counter" }]));
}
