using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using FluentAssertions;

namespace LunaLink.Tests;

public sealed class SecurityTests
{
    private static LunaLinkNodeEntry Entry(string nodeId, params string[] tokens) => new()
    {
        NodeId = nodeId,
        TokenHashes = tokens.Select(LunaLinkNodeRegistry.HashToken).ToList()
    };

    private static Task<TestMaster> PerNodeMaster(ILunaLinkNodeRegistry registry, Action<LunaLinkOptions>? configure = null) =>
        TestMaster.StartAsync(o =>
        {
            o.AuthMode = LunaLinkAuthMode.PerNode;
            o.AuthToken = null;
            configure?.Invoke(o);
        }, registry);

    // A1: a node using another node's NodeId is rejected.
    [Fact]
    public async Task PerNode_RejectsNodeThatUsesAnotherNodesId()
    {
        var registry = new LunaLinkInMemoryNodeRegistry([Entry("node-a", "secret-a"), Entry("node-b", "secret-b")]);
        await using var master = await PerNodeMaster(registry);

        await using var real = await TestNode.ConnectAsync(master.Port);
        (await real.HelloAsync("node-a", "secret-a")).Accepted.Should().BeTrue();

        await using var impostor = await TestNode.ConnectAsync(master.Port);
        var ack = await impostor.HelloAsync("node-a", "secret-b");

        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().StartWith("invalid-credentials");
        real.Connection.IsAlive.Should().BeTrue("newest-wins must not let an impostor disconnect the real node");
        master.Tracker.GetNode("node-a")!.Connection.Should().NotBeSameAs(impostor.Connection);
    }

    [Theory]
    [InlineData("node-x", "secret-a", "unknown-node")]
    [InlineData("node-off", "secret-off", "node-disabled")]
    public async Task PerNode_RejectsUnknownAndDisabledNodes(string nodeId, string token, string code)
    {
        var registry = new LunaLinkInMemoryNodeRegistry([Entry("node-a", "secret-a"), Entry("node-off", "secret-off") with { Enabled = false }]);
        await using var master = await PerNodeMaster(registry, o => o.DetailedRejectReasons = true);
        await using var node = await TestNode.ConnectAsync(master.Port);

        var ack = await node.HelloAsync(nodeId, token);

        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().StartWith(code);
    }

    // A1: two active tokens allow rotation without a reconnect storm.
    [Fact]
    public async Task PerNode_TokenRotationKeepsExistingSessionAndAcceptsBothTokens()
    {
        var registry = new LunaLinkInMemoryNodeRegistry([Entry("node-a", "old")]);
        await using var master = await PerNodeMaster(registry);
        await using var existing = await TestNode.ConnectAsync(master.Port);
        (await existing.HelloAsync("node-a", "old")).Accepted.Should().BeTrue();

        registry.Upsert(Entry("node-a", "old", "new"));
        await Task.Delay(300);
        existing.Connection.IsAlive.Should().BeTrue("adding a token must not disconnect anyone");

        await using (var withNew = await TestNode.ConnectAsync(master.Port))
            (await withNew.HelloAsync("node-a", "new")).Accepted.Should().BeTrue();

        registry.Upsert(Entry("node-a", "new"));
        await using var withOld = await TestNode.ConnectAsync(master.Port);
        (await withOld.HelloAsync("node-a", "old")).Accepted.Should().BeFalse("the retired token no longer works");
    }

    [Fact]
    public async Task FileRegistry_ReloadsWhenTheFileChanges()
    {
        var path = Path.Combine(TestPaths.NewDir(), "nodes.json");
        LunaLinkFileNodeRegistry.Save(path, [Entry("node-a", "one")]);
        var registry = new LunaLinkFileNodeRegistry(path);
        (await registry.FindAsync("node-a", default))!.TokenHashes.Should().ContainSingle();

        await Task.Delay(50);
        LunaLinkFileNodeRegistry.Save(path, [Entry("node-a", "one", "two"), Entry("node-b", "three")]);
        File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddSeconds(1));

        (await registry.FindAsync("node-a", default))!.TokenHashes.Should().HaveCount(2);
        (await registry.FindAsync("node-b", default)).Should().NotBeNull();
    }

    [Fact]
    public void Registry_StoresOnlyTokenDigests()
    {
        var entry = Entry("node-a", "secret");
        entry.TokenHashes.Single().Should().NotContain("secret").And.HaveLength(64);
        LunaLinkNodeRegistry.TokenMatches(entry, "secret").Should().BeTrue();
        LunaLinkNodeRegistry.TokenMatches(entry, "Secret").Should().BeFalse();
        LunaLinkNodeRegistry.TokenMatches(entry, null).Should().BeFalse();
    }

    // A1: certificate bound to NodeId (CN or SAN URI).
    [Fact]
    public async Task Certificate_AcceptsOnlyTheNodeNamedInTheCertificate()
    {
        using var ca = CreateCa();
        using var server = Issue(ca, "localhost", serverAuth: true);
        using var clientA = Issue(ca, "node-a", serverAuth: false);
        using var clientSan = Issue(ca, "not-the-id", serverAuth: false, sanUri: "urn:lunalink:node:node-san");
        using var otherCa = CreateCa();
        using var foreign = Issue(otherCa, "node-a", serverAuth: false);

        await using var master = await TestMaster.StartAsync(o =>
        {
            o.UseTls = true;
            o.AuthMode = LunaLinkAuthMode.Certificate;
            o.AuthToken = null;
            o.Certificate = server;
            o.ClientCertificateAuthority = X509CertificateLoader.LoadCertificate(ca.RawData);
        });

        (await TlsHelloAsync(master.Port, clientA, "node-a")).Accepted.Should().BeTrue();
        (await TlsHelloAsync(master.Port, clientSan, "node-san")).Accepted.Should().BeTrue("a SAN URI binds the node too");
        var wrong = await TlsHelloAsync(master.Port, clientA, "node-b");
        wrong!.Accepted.Should().BeFalse();
        wrong.RejectReason.Should().StartWith("certificate-mismatch");
        (await TlsHelloAsync(master.Port, foreign, "node-a")).Should().BeNull("a certificate from another CA fails the TLS handshake");
    }

    // A2: a node cannot overwrite another node's tags.
    [Fact]
    public async Task Authorization_LogModeDropsValuesForTagsTheNodeDoesNotOwn()
    {
        var mine = Guid.NewGuid();
        var theirs = Guid.NewGuid();
        var registry = new LunaLinkInMemoryNodeRegistry([
            Entry("node-a", "a") with { OwnedTags = [mine.ToString()] },
            Entry("node-b", "b") with { OwnedTags = [theirs.ToString()] }]);
        await using var master = await PerNodeMaster(registry);
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "a")).Accepted.Should().BeTrue();

        await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1,
            Deltas = [Item(mine, 1), Item(theirs, 2)]
        });
        var ack = await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck);

        LunaLinkSerializer.Deserialize<TagDeltaAckMessage>(ack!.Value.Payload, ack.Value.Flags).Accepted.Should().BeTrue();
        master.Callback.Points.Select(p => p.Point.TagId).Should().Equal(mine);
        master.Callback.Unauthorized.Should().ContainSingle(u => u.TagId == theirs && u.NodeId == "node-a");
    }

    [Fact]
    public async Task Authorization_RejectModeRefusesTheBatchAndClosesTheSession()
    {
        var registry = new LunaLinkInMemoryNodeRegistry([Entry("node-a", "a") with { OwnedTags = ["Line1/*"] }]);
        await using var master = await PerNodeMaster(registry, o => o.UnauthorizedTagMode = LunaLinkUnauthorizedTagMode.Reject);
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "a")).Accepted.Should().BeTrue();

        await node.SendAsync(LunaLinkMessageType.TagDelta, new TagDeltaMessage
        {
            NodeSequence = 1,
            Deltas = [Item(Guid.NewGuid(), 1, "Line1/Speed"), Item(Guid.NewGuid(), 2, "Line2/Speed")]
        });
        var ack = await node.ReceiveAsync(LunaLinkMessageType.TagDeltaAck);
        var decoded = LunaLinkSerializer.Deserialize<TagDeltaAckMessage>(ack!.Value.Payload, ack.Value.Flags);
        decoded.Accepted.Should().BeFalse();
        decoded.Error.Should().Be("unauthorized-tag");
        var error = await node.ReceiveAsync(LunaLinkMessageType.Error);
        LunaLinkSerializer.Deserialize<ErrorMessage>(error!.Value.Payload, error.Value.Flags).Code.Should().Be((int)LunaLinkErrorCode.UnauthorizedTag);
        await node.Connection.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        master.Callback.Points.Should().BeEmpty();
    }

    // A2: a write to a read-only tag fails without reaching the node.
    [Fact]
    public async Task Authorization_WriteToReadOnlyTagFailsWithoutReachingTheNode()
    {
        var writable = Guid.NewGuid();
        var readOnly = Guid.NewGuid();
        var registry = new LunaLinkInMemoryNodeRegistry([Entry("node-a", "a") with { WritableTags = [writable.ToString()] }]);
        await using var master = await PerNodeMaster(registry);
        await using var node = await TestNode.ConnectAsync(master.Port);
        (await node.HelloAsync("node-a", "a")).Accepted.Should().BeTrue();

        var refused = await master.Tracker.SendWriteCommandWithResultAsync("node-a", new TagWriteCmdMessage
        {
            TagId = readOnly.ToByteArray(), ValueBytes = [1], DataType = (byte)LunaLinkDataType.Bool
        });

        refused.Status.Should().Be(LunaLinkWriteStatus.Failed);
        refused.ErrorMessage.Should().Be("tag-not-writable");
        (await node.ReceiveAsync(LunaLinkMessageType.TagWriteCmd, timeoutMs: 500)).Should().BeNull();

        var allowed = master.Tracker.SendWriteCommandWithResultAsync("node-a", new TagWriteCmdMessage
        {
            TagId = writable.ToByteArray(), ValueBytes = [1], DataType = (byte)LunaLinkDataType.Bool
        });
        (await node.ReceiveAsync(LunaLinkMessageType.TagWriteCmd)).Should().NotBeNull();
        await allowed;
    }

    [Theory]
    [InlineData("Line1/*", "Line1/Speed", true)]
    [InlineData("Line1/", "Line1/Speed", true)]
    [InlineData("Line1/", "Line10/Speed", false)]
    [InlineData("Line1/Speed", "Line1/Speed", true)]
    [InlineData("*", "anything", true)]
    public void Covers_MatchesPrefixesAndNames(string pattern, string name, bool expected) =>
        LunaLinkNodeRegistry.Covers([pattern], Guid.NewGuid(), name, whenEmpty: false).Should().Be(expected);

    // A5: 1000 silent sockets cannot prevent a valid node from registering.
    [Fact]
    public async Task PreAuth_ThousandSilentSocketsCannotBlockAValidNode()
    {
        await using var master = await TestMaster.StartAsync(o => o.HandshakeTimeoutSeconds = 30);
        var silent = new List<TcpClient>();
        try
        {
            for (var i = 0; i < 1000; i++)
            {
                var s = new TcpClient();
                await s.ConnectAsync(IPAddress.Loopback, master.Port);
                silent.Add(s);
            }
            await ServerIntegrationTests.WaitUntilAsync(
                () => master.Server.UnauthenticatedConnectionCount <= master.Options.MaxUnauthenticatedConnectionsPerIp,
                "the master must cap unauthenticated connections per IP", 15_000);

            await using var node = await TestNode.ConnectAsync(master.Port);
            (await node.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
        }
        finally
        {
            foreach (var s in silent) s.Dispose();
        }
    }

    [Fact]
    public async Task PreAuth_RepeatedFailedHellosLockOutTheIp()
    {
        await using var master = await TestMaster.StartAsync(o => o.FailedHelloLimit = 3);
        for (var i = 0; i < 3; i++)
        {
            await using var bad = await TestNode.ConnectAsync(master.Port);
            (await bad.HelloAsync("node-a", "wrong")).Accepted.Should().BeFalse();
        }

        await using var locked = await TestNode.ConnectAsync(master.Port);
        var error = await locked.ReceiveAsync(LunaLinkMessageType.Error);
        error.Should().NotBeNull();
        LunaLinkSerializer.Deserialize<ErrorMessage>(error!.Value.Payload, error.Value.Flags).Code
            .Should().Be((int)LunaLinkErrorCode.RateLimited);

        await Task.Delay(2200); // first lockout is 2 s
        await using var later = await TestNode.ConnectAsync(master.Port);
        (await later.HelloAsync("node-a", "test-token")).Accepted.Should().BeTrue();
    }

    [Fact]
    public void PreAuth_LockoutDoublesUpToFiveMinutes()
    {
        var now = DateTimeOffset.UtcNow;
        var guard = new LunaLinkPreAuthGuard(new LunaLinkOptions { FailedHelloLimit = 1 }, () => now);
        var lockouts = Enumerable.Range(0, 12).Select(_ => guard.RecordFailure("1.2.3.4")!.Value.TotalSeconds).ToList();
        lockouts.Take(4).Should().Equal(2, 4, 8, 16);
        lockouts.Last().Should().Be(300);
    }

    private static TagDeltaItem Item(Guid id, short value, string? name = null) => new()
    {
        TagId = id.ToByteArray(),
        ValueBytes = LunaLinkValueEncoder.Encode(value, LunaLinkDataType.Int16),
        Quality = (byte)LunaLinkQuality.Good,
        TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataType = (byte)LunaLinkDataType.Int16,
        TagName = name
    };

    internal static X509Certificate2 CreateCa()
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var req = new CertificateRequest("CN=LunaLink Test CA " + Guid.NewGuid().ToString("N")[..8], key, HashAlgorithmName.SHA256);
        req.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        req.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        using var cert = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
        return X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx), null, X509KeyStorageFlags.Exportable);
    }

    internal static X509Certificate2 Issue(X509Certificate2 ca, string cn, bool serverAuth, string? sanUri = null)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var req = new CertificateRequest("CN=" + cn, key, HashAlgorithmName.SHA256);
        req.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        req.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [serverAuth ? new Oid("1.3.6.1.5.5.7.3.1") : new Oid("1.3.6.1.5.5.7.3.2")], false));
        var san = new SubjectAlternativeNameBuilder();
        if (serverAuth) san.AddDnsName(cn);
        if (sanUri != null) san.AddUri(new Uri(sanUri));
        if (serverAuth || sanUri != null) req.CertificateExtensions.Add(san.Build());
        var serial = RandomNumberGenerator.GetBytes(8);
        using var issued = req.Create(ca, DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(10), serial);
        using var withKey = issued.CopyWithPrivateKey(key);
        return X509CertificateLoader.LoadPkcs12(withKey.Export(X509ContentType.Pfx), null, X509KeyStorageFlags.Exportable);
    }

    /// <summary>Connects with TLS 1.3 and a client certificate; null if the TLS handshake or the connection fails.</summary>
    private static async Task<HelloAckMessage?> TlsHelloAsync(int port, X509Certificate2 clientCert, string nodeId)
    {
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, port);
        var ssl = new System.Net.Security.SslStream(tcp.GetStream(), false, (_, _, _, _) => true);
        try
        {
            await ssl.AuthenticateAsClientAsync(new System.Net.Security.SslClientAuthenticationOptions
            {
                TargetHost = "localhost",
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13,
                ClientCertificates = [clientCert]
            });
            var conn = new LunaLinkConnection(ssl, "tls-test", Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance) { IsTls = true };
            var acks = System.Threading.Channels.Channel.CreateUnbounded<LunaLinkFrame>();
            conn.FrameReceived += f => acks.Writer.WriteAsync(f).AsTask();
            conn.Start();
            var (payload, flags) = LunaLinkSerializer.Serialize(new HelloMessage { NodeId = nodeId, NodeName = nodeId });
            await conn.SendAsync(conn.BuildFrame(LunaLinkMessageType.Hello, payload, flags));
            using var cts = new CancellationTokenSource(5000);
            while (true)
            {
                var f = await acks.Reader.ReadAsync(cts.Token);
                if (f.MessageType == LunaLinkMessageType.HelloAck)
                {
                    await conn.DisposeAsync();
                    return LunaLinkSerializer.Deserialize<HelloAckMessage>(f.Payload, f.Flags);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or System.Security.Authentication.AuthenticationException or OperationCanceledException or ObjectDisposedException)
        {
            return null;
        }
    }
}
