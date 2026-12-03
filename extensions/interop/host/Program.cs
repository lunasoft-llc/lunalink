// Interop host for the extensions: LunaLink master + OPC UA facade + MQTT/Sparkplug B bridge + one simulated LunaLink node.
// Used to test the extensions with third-party clients (asyncua, pysparkplug, Ignition).
using LunaLink;
using LunaLink.Bridge.Mqtt;
using LunaLink.OpcUa;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

var env = (string n, string d) => Environment.GetEnvironmentVariable(n) ?? d;
using var lf = LoggerFactory.Create(b => b.AddSimpleConsole(o => o.SingleLine = true).SetMinimumLevel(LogLevel.Information));
var dir = Path.Combine(Path.GetTempPath(), "uahost", Guid.NewGuid().ToString("N"));
Directory.CreateDirectory(dir);
var port = int.Parse(env("LL_PORT", "7795"));

var tracker = new LunaLinkNodeTracker(lf.CreateLogger<LunaLinkNodeTracker>());
ILunaLinkServerCallback callback = new BaseCallback();
LunaLinkMqttBridge? bridge = null;
if (env("MQTT", "") is { Length: > 0 } broker)
{
    bridge = new LunaLinkMqttBridge(callback, tracker, Options.Create(new LunaLinkMqttBridgeOptions
    {
        Host = broker,
        Port = int.Parse(env("MQTT_PORT", "1883")),
        Mode = env("MQTT_MODE", "sparkplug") == "json" ? LunaLinkMqttMode.Json : LunaLinkMqttMode.SparkplugB,
        GroupId = "Interop",
        HostApplicationId = env("SPB_HOST_ID", "") is { Length: > 0 } h ? h : null,
    }), lf);
    callback = bridge;
}
LunaLinkOpcUaServer? opcUa = null;
if (env("OPCUA_PORT", "") is { Length: > 0 } uaPort)
{
    opcUa = new LunaLinkOpcUaServer(tracker, Options.Create(new LunaLinkOpcUaOptions
    {
        Port = int.Parse(uaPort),
        AllowSecurityNone = true,
        PkiPath = Path.Combine(dir, "pki"),
        AutoAcceptUntrustedClientCertificates = true,
        Users = new Dictionary<string, string> { ["operator"] = "op-pass" },
    }), lf.CreateLogger<LunaLinkOpcUaServer>());
    callback = opcUa.Decorate(callback);
    await opcUa.StartAsync();
}
if (bridge != null) await bridge.StartAsync();

var server = new LunaLinkServer(lf.CreateLogger<LunaLinkServer>(), Options.Create(new LunaLinkOptions
{
    Port = port, AuthToken = "interop-token", InboxPath = Path.Combine(dir, "inbox.db")
}), tracker, callback);
await server.StartAsync(default);

var nodeOptions = Options.Create(new LunaLinkOptions
{
    MasterHost = "127.0.0.1", Port = port, NodeId = "boiler-1", NodeName = "Boiler 1", AuthToken = "interop-token",
    CommandStatePath = Path.Combine(dir, "commands.db"), ReconnectDelaySeconds = 1
});
var node = new NodeCallback();
var client = new LunaLinkClient(lf.CreateLogger<LunaLinkClient>(), nodeOptions, node,
    new LunaLinkOutbox(nodeOptions, lf.CreateLogger<LunaLinkOutbox>(), Path.Combine(dir, "outbox.db")));
await client.StartAsync(default);
Console.WriteLine($"READY opc.tcp://localhost:{env("OPCUA_PORT", "-")}/LunaLink");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
var runSeconds = int.Parse(env("RUN_SECONDS", "600"));
var stopAt = DateTime.UtcNow.AddSeconds(runSeconds);
var i = 0;
while (!cts.IsCancellationRequested && DateTime.UtcNow < stopAt)
{
    i++;
    if (client.IsRegistered)
        await client.SendTagDeltaAsync(node.Values(i));
    try { await Task.Delay(1000, cts.Token); } catch (OperationCanceledException) { }
}
await client.StopAsync(default);
await server.StopAsync(default);
if (bridge != null) await bridge.StopAsync();
if (opcUa != null) await opcUa.StopAsync();

sealed class BaseCallback : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remote, CancellationToken ct) => Task.CompletedTask;
    public Task ProcessBatchAsync(string nodeId, long seq, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct) => Task.CompletedTask;
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());
}

sealed class NodeCallback : ILunaLinkClientCallback
{
    public static readonly Guid Temp = Guid.Parse("11111111-0000-0000-0000-000000000001");
    public static readonly Guid Pressure = Guid.Parse("11111111-0000-0000-0000-000000000002");
    public static readonly Guid Setpoint = Guid.Parse("11111111-0000-0000-0000-000000000003");
    public static readonly Guid Counter = Guid.Parse("11111111-0000-0000-0000-000000000004");
    public static readonly Guid State = Guid.Parse("11111111-0000-0000-0000-000000000005");
    public static readonly Guid Running = Guid.Parse("11111111-0000-0000-0000-000000000006");
    private double _setpoint = 50;

    public IEnumerable<(Guid, string?, object?, LunaLinkQuality, DateTimeOffset, LunaLinkDataType)> Values(int i)
    {
        var now = DateTimeOffset.UtcNow;
        yield return (Temp, "Temperature", _setpoint + Math.Sin(i / 5.0), LunaLinkQuality.Good, now, LunaLinkDataType.Float64);
        yield return (Pressure, "Pressure", (float)(1.2 + i % 10 / 100.0), LunaLinkQuality.Good, now, LunaLinkDataType.Float32);
        yield return (Setpoint, "Setpoint", _setpoint, LunaLinkQuality.Good, now, LunaLinkDataType.Float64);
        yield return (Counter, "Counter", i, LunaLinkQuality.Good, now, LunaLinkDataType.Int32);
        yield return (State, "State", i % 2 == 0 ? "heating" : "holding", LunaLinkQuality.Good, now, LunaLinkDataType.String);
        yield return (Running, "Running", true, LunaLinkQuality.Good, now, LunaLinkDataType.Bool);
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());
    public Task ProcessDataPointAsync(Guid a, string? b, object? c, LunaLinkQuality q, DateTimeOffset d, LunaLinkDataType e) => Task.CompletedTask;
    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct)
    {
        Console.WriteLine($"NODE-WRITE {tagName ?? tagId.ToString()}={value}");
        if (tagId != Setpoint || value is not double v || v < 0 || v > 100) return Task.FromResult(false);
        _setpoint = v;
        return Task.FromResult(true);
    }
    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(1);
    public Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) => Task.FromResult(new LunaLinkInventory([],
    [
        Tag(Temp, "Temperature", "Boiler water temperature", "degC", "Plant/Boiler/Temperature", nameof(LunaLinkDataType.Float64), 0, 120, false),
        Tag(Pressure, "Pressure", "Boiler pressure", "bar", "Plant/Boiler/Pressure", nameof(LunaLinkDataType.Float32), 0, 10, false),
        Tag(Setpoint, "Setpoint", "Temperature setpoint", "degC", "Plant/Boiler/Setpoint", nameof(LunaLinkDataType.Float64), 0, 100, true),
        Tag(Counter, "Counter", "Cycle counter", "", "Plant/Boiler/Counter", nameof(LunaLinkDataType.Int32), null, null, false),
        Tag(State, "State", "Operating state", "", "Plant/Boiler/State", nameof(LunaLinkDataType.String), null, null, false),
        Tag(Running, "Running", "Burner running", "", "Plant/Boiler/Running", nameof(LunaLinkDataType.Bool), null, null, false),
    ]));

    private static LunaLinkTagInventory Tag(Guid id, string name, string desc, string unit, string path, string type, double? lo, double? hi, bool w) =>
        new(id.ToString(), name, desc, unit, null, 0, type, 0) { Path = path, RangeLow = lo, RangeHigh = hi, Writable = w };
}
