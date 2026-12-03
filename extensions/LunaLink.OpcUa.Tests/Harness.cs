using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using LunaLink;
using LunaLink.OpcUa;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Opc.Ua;
using Opc.Ua.Client;

namespace LunaLink.OpcUa.Tests;

internal static class TestUtil
{
    public static int GetFreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    public static string NewDir()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lunalink-opcua-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    public static async Task WaitUntilAsync(Func<bool> condition, string because, int timeoutMs = 10_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException(because);
            await Task.Delay(25);
        }
    }

    public static async Task<T> WaitForAsync<T>(Func<Task<T>> read, Func<T, bool> done, string because, int timeoutMs = 10_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (true)
        {
            var value = await read();
            if (done(value)) return value;
            if (DateTime.UtcNow > deadline) throw new TimeoutException(because + " (last: " + value + ")");
            await Task.Delay(50);
        }
    }
}

/// <summary>Master callback of the "application": records what the decorator forwards.</summary>
internal sealed class AppServerCallback : ILunaLinkServerCallback
{
    public readonly ConcurrentQueue<(string NodeId, LunaLinkDataPoint Point)> Points = new();
    public int Hellos;
    public int Disconnects;

    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        Interlocked.Increment(ref Hellos);
        return Task.CompletedTask;
    }

    public Task ProcessBatchAsync(string nodeId, long nodeSequence, IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
    {
        foreach (var p in points) Points.Enqueue((nodeId, p));
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task OnNodeDisconnectedAsync(string nodeId, LunaLinkDisconnectReason reason, CancellationToken ct)
    {
        Interlocked.Increment(ref Disconnects);
        return Task.CompletedTask;
    }
}

/// <summary>Node callback: a fixed tag inventory and a recording write handler.</summary>
internal sealed class AppNodeCallback : ILunaLinkClientCallback
{
    public LunaLinkTagInventory[] Tags { get; set; } = [];
    public readonly ConcurrentQueue<(Guid TagId, string? Name, object? Value)> Writes = new();
    public bool WriteResult { get; set; } = true;

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) => Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType) =>
        Task.CompletedTask;

    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct)
    {
        Writes.Enqueue((tagId, tagName, value));
        return Task.FromResult(WriteResult);
    }

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) => Task.FromResult(0);

    public Task<LunaLinkInventory> GetInventoryAsync(CancellationToken ct) => Task.FromResult(new LunaLinkInventory([], Tags));
}

/// <summary>
/// A LunaLink master, a LunaLink OPC UA server on a free port and helpers to start nodes, all in this process.
/// </summary>
internal sealed class Rig : IAsyncDisposable
{
    public const string Token = "test-token";

    public LunaLinkServer Master { get; private set; } = null!;
    public LunaLinkNodeTracker Tracker { get; private set; } = null!;
    public LunaLinkOpcUaServer OpcUa { get; private set; } = null!;
    public AppServerCallback AppCallback { get; } = new();
    public int MasterPort { get; private set; }
    public string OpcUaPki { get; } = Path.Combine(TestUtil.NewDir(), "pki");
    public string EndpointUrl => OpcUa.EndpointUrl;
    private readonly List<NodeRig> _nodes = new();

    public static async Task<Rig> StartAsync(Action<LunaLinkOpcUaOptions>? configure = null, Func<Rig, Task>? beforeOpcUaStarts = null)
    {
        var rig = new Rig();
        rig.MasterPort = TestUtil.GetFreePort();
        rig.Tracker = new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance);

        var opcPort = TestUtil.GetFreePort();
        var options = new LunaLinkOpcUaOptions
        {
            EndpointUrl = $"opc.tcp://localhost:{opcPort}/LunaLink",
            AllowSecurityNone = true,
            PkiPath = rig.OpcUaPki,
            AutoAcceptUntrustedClientCertificates = true,
            SecurityPolicies = new List<LunaLinkOpcUaSecurity>()
        };
        configure?.Invoke(options);
        rig.OpcUa = new LunaLinkOpcUaServer(rig.Tracker, Options.Create(options));

        var masterOptions = new LunaLinkOptions
        {
            Port = rig.MasterPort,
            AuthToken = Token,
            HandshakeTimeoutSeconds = 2,
            InboxPath = Path.Combine(TestUtil.NewDir(), "inbox.db")
        };
        rig.Master = new LunaLinkServer(NullLogger<LunaLinkServer>.Instance, Options.Create(masterOptions), rig.Tracker,
            rig.OpcUa.Decorate(rig.AppCallback));

        if (beforeOpcUaStarts == null) await rig.OpcUa.StartAsync();
        await rig.Master.StartAsync(CancellationToken.None);
        await TestUtil.WaitUntilAsync(() => rig.Master.IsListening, "master did not start");
        if (beforeOpcUaStarts != null) { await beforeOpcUaStarts(rig); await rig.OpcUa.StartAsync(); }
        return rig;
    }

    public async Task<NodeRig> StartNodeAsync(string nodeId, AppNodeCallback callback, string? dir = null)
    {
        var node = await NodeRig.StartAsync(MasterPort, nodeId, callback, dir);
        _nodes.Add(node);
        return node;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var n in _nodes) await n.DisposeAsync();
        await OpcUa.DisposeAsync();
        try { await Master.StopAsync(CancellationToken.None); } catch { }
        Master.Dispose();
    }
}

internal sealed class NodeRig : IAsyncDisposable
{
    public LunaLinkClient Client { get; private set; } = null!;
    private LunaLinkOutbox _outbox = null!;
    public AppNodeCallback Callback { get; private set; } = null!;
    public string Dir { get; private set; } = "";

    public static async Task<NodeRig> StartAsync(int port, string nodeId, AppNodeCallback callback, string? dir = null)
    {
        dir ??= TestUtil.NewDir();
        var options = new LunaLinkOptions
        {
            MasterHost = "127.0.0.1",
            Port = port,
            NodeId = nodeId,
            NodeName = nodeId + " name",
            AuthToken = Rig.Token,
            ReconnectDelaySeconds = 1,
            AckTimeoutSeconds = 3,
            MaxRetryDelaySeconds = 1,
            CommandStatePath = Path.Combine(dir, "commands.db"),
        };
        var opts = Options.Create(options);
        var node = new NodeRig { Callback = callback, Dir = dir };
        node._outbox = new LunaLinkOutbox(opts, NullLogger<LunaLinkOutbox>.Instance, Path.Combine(dir, "outbox.db"));
        node.Client = new LunaLinkClient(NullLogger<LunaLinkClient>.Instance, opts, callback, node._outbox);
        await node.Client.StartAsync(CancellationToken.None);
        await TestUtil.WaitUntilAsync(() => node.Client.IsRegistered, nodeId + " did not register");
        return node;
    }

    public Task PublishAsync(Guid id, string name, object? value, LunaLinkDataType type, LunaLinkQuality quality = LunaLinkQuality.Good) =>
        Client.SendTagDeltaAsync([(id, (string?)name, value, quality, DateTimeOffset.UtcNow, type)]);

    public async Task StopAsync()
    {
        try { await Client.StopAsync(CancellationToken.None); } catch { }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        Client.Dispose();
        await _outbox.DisposeAsync();
    }
}

/// <summary>A minimal OPC Foundation client session.</summary>
internal sealed class OpcClient : IAsyncDisposable
{
    public ISession Session { get; private set; } = null!;
    public ushort Ns { get; private set; }
    private readonly ITelemetryContext _telemetry = DefaultTelemetry.Create(_ => { });

    public static async Task<OpcClient> ConnectAsync(string url, MessageSecurityMode mode = MessageSecurityMode.None,
        string securityPolicy = SecurityPolicies.None, IUserIdentity? identity = null)
    {
        var c = new OpcClient();
        var pki = Path.Combine(TestUtil.NewDir(), "client-pki");
        var config = new ApplicationConfiguration(c._telemetry)
        {
            ApplicationName = "LunaLink OPC UA test client",
            ApplicationUri = "urn:localhost:LunaSoft:LunaLinkTestClient",
            ApplicationType = ApplicationType.Client,
            SecurityConfiguration = new SecurityConfiguration
            {
                ApplicationCertificate = new CertificateIdentifier
                {
                    StoreType = CertificateStoreType.Directory,
                    StorePath = Path.Combine(pki, "own"),
                    SubjectName = "CN=LunaLink OPC UA test client, O=LunaSoft, DC=localhost"
                },
                TrustedPeerCertificates = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "trusted") },
                TrustedIssuerCertificates = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "issuer") },
                RejectedCertificateStore = new CertificateTrustList { StoreType = CertificateStoreType.Directory, StorePath = Path.Combine(pki, "rejected") },
                AutoAcceptUntrustedCertificates = true,
                AddAppCertToTrustedStore = true
            },
            TransportQuotas = new TransportQuotas { OperationTimeout = 15000 },
            ClientConfiguration = new ClientConfiguration { DefaultSessionTimeout = 60000 }
        };
        await config.ValidateAsync(ApplicationType.Client);
        if (mode != MessageSecurityMode.None)
        {
            var app = new Opc.Ua.Configuration.ApplicationInstance(config, c._telemetry) { ApplicationName = config.ApplicationName, ApplicationType = ApplicationType.Client };
            (await app.CheckApplicationInstanceCertificatesAsync(true, 12)).Should().BeTrue();
        }

        var description = await SelectEndpointAsync(config, url, mode, securityPolicy, c._telemetry);
        var endpoint = new ConfiguredEndpoint(null, description, EndpointConfiguration.Create(config));
        c.Session = await new DefaultSessionFactory(c._telemetry).CreateAsync(config, endpoint, false, "test", 60000, identity ?? new UserIdentity(), null);
        c.Ns = (ushort)c.Session.NamespaceUris.GetIndex(LunaLinkNodeManagerNamespace);
        return c;
    }

    public const string LunaLinkNodeManagerNamespace = "urn:lunasoft:lunalink:opcua";

    private static async Task<EndpointDescription> SelectEndpointAsync(ApplicationConfiguration config, string url, MessageSecurityMode mode, string policy, ITelemetryContext telemetry)
    {
        using var discovery = await DiscoveryClient.CreateAsync(config, new Uri(url), DiagnosticsMasks.None, CancellationToken.None);
        var endpoints = await discovery.GetEndpointsAsync(null);
        return endpoints.First(e => e.SecurityMode == mode && e.SecurityPolicyUri == policy);
    }

    public NodeId Id(string path) => new("LunaLink/" + path, Ns);

    public Task<DataValue> ReadAsync(NodeId id) => ReadAttrAsync(id, Attributes.Value);

    public async Task<DataValue> ReadAttrAsync(NodeId id, uint attributeId)
    {
        var response = await Session.ReadAsync(null, 0, TimestampsToReturn.Both,
            new ReadValueIdCollection { new ReadValueId { NodeId = id, AttributeId = attributeId } }, CancellationToken.None);
        return response.Results[0];
    }

    /// <summary>Browse the hierarchical children (Organizes, HasComponent) of a node.</summary>
    public async Task<ReferenceDescriptionCollection> BrowseAsync(NodeId id, uint nodeClassMask = 0, NodeId? referenceType = null)
    {
        var browse = new BrowseDescriptionCollection
        {
            new BrowseDescription
            {
                NodeId = id,
                BrowseDirection = BrowseDirection.Forward,
                ReferenceTypeId = referenceType ?? ReferenceTypeIds.HierarchicalReferences,
                IncludeSubtypes = true,
                NodeClassMask = nodeClassMask,
                ResultMask = (uint)BrowseResultMask.All
            }
        };
        var response = await Session.BrowseAsync(null, null, 0, browse, CancellationToken.None);
        return response.Results[0].References;
    }

    /// <summary>Walk Objects, LunaLink, node, folders by browse name (a real browse at every level).</summary>
    public async Task<NodeId> BrowseToAsync(params string[] names)
    {
        var current = ObjectIds.ObjectsFolder;
        foreach (var name in names)
        {
            var children = await BrowseAsync(current);
            var child = children.FirstOrDefault(r => r.BrowseName.Name == name)
                ?? throw new InvalidOperationException($"'{name}' not found under {current}; children: {string.Join(", ", children.Select(r => r.BrowseName.Name))}");
            current = ExpandedNodeId.ToNodeId(child.NodeId, Session.NamespaceUris);
        }
        return current;
    }

    /// <summary>Reads a property (EngineeringUnits, EURange) of a variable through a browse of its HasProperty references.</summary>
    public async Task<DataValue?> ReadPropertyAsync(NodeId variable, string name)
    {
        var props = await BrowseAsync(variable, 0, ReferenceTypeIds.HasProperty);
        var p = props.FirstOrDefault(r => r.BrowseName.Name == name);
        if (p == null) return null;
        return await ReadAsync(ExpandedNodeId.ToNodeId(p.NodeId, Session.NamespaceUris));
    }

    public async Task<StatusCode> WriteAsync(NodeId id, object value)
    {
        var values = new WriteValueCollection
        {
            new WriteValue { NodeId = id, AttributeId = Attributes.Value, Value = new DataValue(new Variant(value)) }
        };
        var response = await Session.WriteAsync(null, values, CancellationToken.None);
        return response.Results[0];
    }

    public async ValueTask DisposeAsync()
    {
        try { await Session.CloseAsync(CancellationToken.None); } catch { }
        Session.Dispose();
    }
}
