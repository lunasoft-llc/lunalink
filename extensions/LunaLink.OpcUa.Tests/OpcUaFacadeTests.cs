using FluentAssertions;
using LunaLink;
using LunaLink.OpcUa;
using Opc.Ua;
using Microsoft.Extensions.DependencyInjection;
using Opc.Ua.Client;

namespace LunaLink.OpcUa.Tests;

public sealed class OpcUaFacadeTests
{
    private static readonly Guid TempId = Guid.NewGuid();
    private static readonly Guid SetpointId = Guid.NewGuid();
    private static readonly Guid RunningId = Guid.NewGuid();
    private static readonly Guid CountsId = Guid.NewGuid();

    private static AppNodeCallback NodeWithTags() => new()
    {
        Tags =
        [
            new LunaLinkTagInventory(TempId.ToString(), "Temperature", "Boiler outlet temperature", "°C", null, 1, "Float64", 0)
            {
                Path = "Plant/Line1/Temperature", RangeLow = -20, RangeHigh = 120, Writable = false
            },
            new LunaLinkTagInventory(SetpointId.ToString(), "Setpoint", "Pressure setpoint", "bar", null, 1, "Float64", 0)
            {
                Path = "Plant/Line1/Setpoint", RangeLow = 0, RangeHigh = 10, Writable = true
            },
            new LunaLinkTagInventory(RunningId.ToString(), "Running", "Pump running", "", null, 1, "Bool", 0)
            {
                Path = "Plant/Pump/Running", Writable = false
            },
            new LunaLinkTagInventory(CountsId.ToString(), "Counts", "Pulse counts", "", null, 1, "Int64Array", 0)
            {
                Path = "Plant/Pump/Counts"
            }
        ]
    };

    private static async Task<NodeId> WaitForTagAsync(OpcClient opc, params string[] names)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (true)
        {
            try { return await opc.BrowseToAsync(names); }
            catch (InvalidOperationException) when (DateTime.UtcNow < deadline) { await Task.Delay(100); }
        }
    }

    [Fact]
    public async Task Browse_ShowsTagsWithUnitRangeAndDescription()
    {
        await using var rig = await Rig.StartAsync();
        await using var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);

        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");

        // Description attribute.
        var description = await opc.ReadAttrAsync(temp, Attributes.Description);
        ((LocalizedText)description.Value).Text.Should().Be("Boiler outlet temperature");

        // Engineering unit and range as properties.
        var eu = await opc.ReadPropertyAsync(temp, "EngineeringUnits");
        eu.Should().NotBeNull();
        ExtensionObject.ToEncodeable((ExtensionObject)eu!.Value).Should().BeOfType<EUInformation>()
            .Which.DisplayName.Text.Should().Be("°C");
        var range = await opc.ReadPropertyAsync(temp, "EURange");
        range.Should().NotBeNull();
        var r = (Opc.Ua.Range)ExtensionObject.ToEncodeable((ExtensionObject)range!.Value);
        r.Low.Should().Be(-20);
        r.High.Should().Be(120);

        // Data types and value ranks.
        (await opc.ReadAttrAsync(temp, Attributes.DataType)).Value.Should().Be(DataTypeIds.Double);
        var counts = await opc.BrowseToAsync("LunaLink", "node1", "Plant", "Pump", "Counts");
        (await opc.ReadAttrAsync(counts, Attributes.DataType)).Value.Should().Be(DataTypeIds.Int64);
        (await opc.ReadAttrAsync(counts, Attributes.ValueRank)).Value.Should().Be(ValueRanks.OneDimension);
        var running = await opc.BrowseToAsync("LunaLink", "node1", "Plant", "Pump", "Running");
        (await opc.ReadAttrAsync(running, Attributes.DataType)).Value.Should().Be(DataTypeIds.Boolean);

        // Access levels: only the writable tag is writable.
        var setpoint = await opc.BrowseToAsync("LunaLink", "node1", "Plant", "Line1", "Setpoint");
        ((byte)(await opc.ReadAttrAsync(setpoint, Attributes.UserAccessLevel)).Value & AccessLevels.CurrentWrite).Should().NotBe(0);
        ((byte)(await opc.ReadAttrAsync(temp, Attributes.UserAccessLevel)).Value & AccessLevels.CurrentWrite).Should().Be(0);
    }

    [Fact]
    public async Task Read_ReturnsValueQualityAndSourceTimestamp()
    {
        await using var rig = await Rig.StartAsync();
        await using var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");

        var before = await opc.ReadAsync(temp);
        StatusCode.IsBad(before.StatusCode).Should().BeTrue("no value has been published yet");

        var stamp = DateTimeOffset.UtcNow.AddMinutes(-1);
        await node.Client.SendTagDeltaAsync([(TempId, "Temperature", (object?)21.5, LunaLinkQuality.Good, stamp, LunaLinkDataType.Float64)]);
        var value = await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), v => StatusCode.IsGood(v.StatusCode), "value did not arrive");
        value.Value.Should().Be(21.5);
        value.SourceTimestamp.Should().BeCloseTo(stamp.UtcDateTime, TimeSpan.FromSeconds(1));

        await node.PublishAsync(TempId, "Temperature", 22.0, LunaLinkDataType.Float64, LunaLinkQuality.Uncertain);
        var uncertain = await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), v => StatusCode.IsUncertain(v.StatusCode), "uncertain quality did not arrive");
        uncertain.Value.Should().Be(22.0);
        await node.PublishAsync(TempId, "Temperature", 23.0, LunaLinkDataType.Float64, LunaLinkQuality.Bad);
        await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), v => StatusCode.IsBad(v.StatusCode), "bad quality did not arrive");

        // Array and bool values.
        var counts = await opc.BrowseToAsync("LunaLink", "node1", "Plant", "Pump", "Counts");
        await node.PublishAsync(CountsId, "Counts", new long[] { 1, 2, 3 }, LunaLinkDataType.Int64Array);
        var arr = await TestUtil.WaitForAsync(() => opc.ReadAsync(counts), v => v.Value is long[], "array did not arrive");
        ((long[])arr.Value).Should().Equal(1, 2, 3);
        var running = await opc.BrowseToAsync("LunaLink", "node1", "Plant", "Pump", "Running");
        await node.PublishAsync(RunningId, "Running", true, LunaLinkDataType.Bool);
        (await TestUtil.WaitForAsync(() => opc.ReadAsync(running), v => v.Value is bool, "bool did not arrive")).Value.Should().Be(true);

        // The application callback still saw every value.
        rig.AppCallback.Points.Select(p => p.Point.TagId).Should().Contain([TempId, CountsId, RunningId]);
    }

    [Fact]
    public async Task Subscription_ReceivesChangeAfterNodePublishes()
    {
        await using var rig = await Rig.StartAsync();
        await using var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");

        var received = new System.Collections.Concurrent.ConcurrentQueue<object?>();
        var subscription = new Subscription(opc.Session.DefaultSubscription) { PublishingInterval = 100, PublishingEnabled = true };
        var item = new MonitoredItem(subscription.DefaultItem)
        {
            StartNodeId = temp, AttributeId = Attributes.Value, SamplingInterval = 50, QueueSize = 10, DiscardOldest = true
        };
        item.Notification += (mi, e) =>
        {
            foreach (var v in mi.DequeueValues()) if (StatusCode.IsGood(v.StatusCode)) received.Enqueue(v.Value);
        };
        subscription.AddItem(item);
        opc.Session.AddSubscription(subscription);
        await subscription.CreateAsync();
        await subscription.ApplyChangesAsync();

        await node.PublishAsync(TempId, "Temperature", 31.0, LunaLinkDataType.Float64);
        await TestUtil.WaitUntilAsync(() => received.Contains(31.0), "subscription did not deliver the first value");
        await node.PublishAsync(TempId, "Temperature", 32.0, LunaLinkDataType.Float64);
        await TestUtil.WaitUntilAsync(() => received.Contains(32.0), "subscription did not deliver the change");
    }

    [Fact]
    public async Task Write_ToWritableTag_ReachesNodeCallback()
    {
        await using var rig = await Rig.StartAsync();
        var callback = NodeWithTags();
        await using var node = await rig.StartNodeAsync("node1", callback);
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var setpoint = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Setpoint");

        var status = await opc.WriteAsync(setpoint, 7.5);
        StatusCode.IsGood(status).Should().BeTrue(status.ToString());

        callback.Writes.Should().ContainSingle();
        var (tagId, name, value) = callback.Writes.Single();
        tagId.Should().Be(SetpointId);
        name.Should().Be("Setpoint");
        Convert.ToDouble(value).Should().Be(7.5);
    }

    [Fact]
    public async Task Write_NodeRejectsWrite_ReturnsBadStatus()
    {
        await using var rig = await Rig.StartAsync();
        var callback = NodeWithTags();
        callback.WriteResult = false;
        await using var node = await rig.StartNodeAsync("node1", callback);
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var setpoint = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Setpoint");

        var status = await opc.WriteAsync(setpoint, 7.5);
        StatusCode.IsBad(status).Should().BeTrue();
        status.Code.Should().Be(StatusCodes.BadInternalError);
        callback.Writes.Should().ContainSingle("the node saw the command and refused it");
    }

    [Fact]
    public async Task Write_ToReadOnlyTag_FailsWithBadStatusAndNeverReachesNode()
    {
        await using var rig = await Rig.StartAsync();
        var callback = NodeWithTags();
        await using var node = await rig.StartNodeAsync("node1", callback);
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");

        var status = await opc.WriteAsync(temp, 99.0);
        StatusCode.IsBad(status).Should().BeTrue();
        status.Code.Should().Be(StatusCodes.BadNotWritable);
        await Task.Delay(200);
        callback.Writes.Should().BeEmpty();
    }

    [Fact]
    public async Task Writes_DisabledByOption_MakeEveryTagReadOnly()
    {
        await using var rig = await Rig.StartAsync(o => o.EnableWrites = false);
        var callback = NodeWithTags();
        await using var node = await rig.StartNodeAsync("node1", callback);
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var setpoint = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Setpoint");

        var status = await opc.WriteAsync(setpoint, 1.0);
        status.Code.Should().Be(StatusCodes.BadNotWritable);
        callback.Writes.Should().BeEmpty();
    }

    [Fact]
    public async Task Online_FlipsFalseAfterNodeStops_AndBackAfterReconnect()
    {
        await using var rig = await Rig.StartAsync();
        var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var online = await WaitForTagAsync(opc, "LunaLink", "node1", "Online");
        var lastSeen = await opc.BrowseToAsync("LunaLink", "node1", "LastSeen");
        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");

        (await TestUtil.WaitForAsync(() => opc.ReadAsync(online), v => Equals(v.Value, true), "node did not show as online")).Value.Should().Be(true);
        await node.PublishAsync(TempId, "Temperature", 20.0, LunaLinkDataType.Float64);
        await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), v => StatusCode.IsGood(v.StatusCode), "value did not arrive");
        var seen = (DateTime)(await opc.ReadAsync(lastSeen)).Value;
        seen.Should().BeCloseTo(DateTime.UtcNow, TimeSpan.FromSeconds(30));

        await node.StopAsync();
        (await TestUtil.WaitForAsync(() => opc.ReadAsync(online), v => Equals(v.Value, false), "Online did not flip to false")).Value.Should().Be(false);
        var stale = await opc.ReadAsync(temp);
        stale.StatusCode.Code.Should().Be(StatusCodes.UncertainLastUsableValue, "values of an offline node are marked as no longer updated");
        stale.Value.Should().Be(20.0, "the last value is kept");

        // Reconnect: Online returns and the inventory is refreshed.
        await using var again = await rig.StartNodeAsync("node1", NodeWithTags(), node.Dir);
        (await TestUtil.WaitForAsync(() => opc.ReadAsync(online), v => Equals(v.Value, true), "Online did not return")).Value.Should().Be(true);
        await again.PublishAsync(TempId, "Temperature", 25.0, LunaLinkDataType.Float64);
        await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), v => StatusCode.IsGood(v.StatusCode) && Equals(v.Value, 25.0), "value after reconnect did not arrive");
    }

    [Fact]
    public async Task NodeThatConnectedBeforeOpcUaStarted_IsPublishedOnStart()
    {
        AppNodeCallback? cb = NodeWithTags();
        NodeRig? early = null;
        await using var rig = await Rig.StartAsync(beforeOpcUaStarts: async r => early = await r.StartNodeAsync("late", cb));
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        await WaitForTagAsync(opc, "LunaLink", "late", "Plant", "Line1", "Temperature");
    }

    [Fact]
    public async Task ValuesArrivingBeforeDiscoveryFinishes_AreKeptAndAppliedToTheDiscoveredTag()
    {
        await using var rig = await Rig.StartAsync();
        await using var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await node.PublishAsync(TempId, "Temperature", 18.5, LunaLinkDataType.Float64);
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        var temp = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");
        var v = await TestUtil.WaitForAsync(() => opc.ReadAsync(temp), x => StatusCode.IsGood(x.StatusCode), "value lost");
        v.Value.Should().Be(18.5);
    }

    [Fact]
    public async Task TagNotInInventory_GetsAVariableNamedAfterTheTag()
    {
        await using var rig = await Rig.StartAsync();
        await using var node = await rig.StartNodeAsync("node1", new AppNodeCallback());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl);
        await node.PublishAsync(Guid.NewGuid(), "Plant/Extra/Level", 5, LunaLinkDataType.Int32);
        var level = await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Extra", "Level");
        (await TestUtil.WaitForAsync(() => opc.ReadAsync(level), x => StatusCode.IsGood(x.StatusCode), "value lost")).Value.Should().Be(5);
    }

    [Fact]
    public async Task SecureEndpoint_WithAutoCreatedCertificate_AcceptsSignAndEncryptSession()
    {
        await using var rig = await Rig.StartAsync(o =>
        {
            o.AllowSecurityNone = false;
            o.SecurityPolicies = new List<LunaLinkOpcUaSecurity> { LunaLinkOpcUaSecurity.Basic256Sha256SignAndEncrypt };
        });
        await using var node = await rig.StartNodeAsync("node1", NodeWithTags());
        await using var opc = await OpcClient.ConnectAsync(rig.EndpointUrl, MessageSecurityMode.SignAndEncrypt, SecurityPolicies.Basic256Sha256);
        await WaitForTagAsync(opc, "LunaLink", "node1", "Plant", "Line1", "Temperature");
        Directory.GetFiles(Path.Combine(rig.OpcUaPki, "own", "certs")).Should().NotBeEmpty("a self-signed certificate was created");
    }

    [Fact]
    public async Task SecurityNone_IsNotOfferedUnlessEnabled()
    {
        await using var rig = await Rig.StartAsync(o =>
        {
            o.AllowSecurityNone = false;
            o.SecurityPolicies = new List<LunaLinkOpcUaSecurity> { LunaLinkOpcUaSecurity.Basic256Sha256SignAndEncrypt };
        });
        var act = async () => { await using var _ = await OpcClient.ConnectAsync(rig.EndpointUrl); };
        await act.Should().ThrowAsync<Exception>();
    }

    [Fact]
    public async Task Login_WhenAnonymousDisabled_RequiresKnownUser()
    {
        await using var rig = await Rig.StartAsync(o =>
        {
            o.AllowAnonymous = false;
            o.Users = new Dictionary<string, string> { ["operator"] = "s3cret" };
        });
        var anonymous = async () => { await using var _ = await OpcClient.ConnectAsync(rig.EndpointUrl); };
        await anonymous.Should().ThrowAsync<Exception>();
    }

    [Fact]
    public async Task Login_WithUserNameAndPassword_AcceptsRightAndRefusesWrong()
    {
        await using var rig = await Rig.StartAsync(o =>
        {
            o.AllowAnonymous = false;
            o.Users = new Dictionary<string, string> { ["operator"] = "s3cret" };
        });
        await using var ok = await OpcClient.ConnectAsync(rig.EndpointUrl, identity: new UserIdentity("operator", System.Text.Encoding.UTF8.GetBytes("s3cret")));
        ok.Session.Connected.Should().BeTrue();
        var wrong = async () => { await using var _ = await OpcClient.ConnectAsync(rig.EndpointUrl, identity: new UserIdentity("operator", System.Text.Encoding.UTF8.GetBytes("nope"))); };
        await wrong.Should().ThrowAsync<Exception>();
    }

    [Fact]
    public async Task DependencyInjection_DecoratesTheApplicationCallbackAndStartsTheServer()
    {
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        var app = new AppServerCallback();
        services.AddLogging();
        services.AddSingleton(new LunaLinkNodeTracker(Microsoft.Extensions.Logging.Abstractions.NullLogger<LunaLinkNodeTracker>.Instance));
        services.AddSingleton<ILunaLinkServerCallback>(app);
        services.AddLunaLinkOpcUa(o =>
        {
            o.EndpointUrl = $"opc.tcp://localhost:{TestUtil.GetFreePort()}/LunaLink";
            o.AllowSecurityNone = true;
            o.SecurityPolicies = new List<LunaLinkOpcUaSecurity>();
            o.PkiPath = Path.Combine(TestUtil.NewDir(), "pki");
        });
        await using var provider = services.BuildServiceProvider();

        var callback = provider.GetRequiredService<ILunaLinkServerCallback>();
        callback.Should().BeOfType<LunaLinkOpcUaCallback>();
        await callback.OnNodeHelloAsync("n", "N", "127.0.0.1", CancellationToken.None);
        app.Hellos.Should().Be(1, "the decorator forwards to the application callback");

        var hosted = provider.GetServices<Microsoft.Extensions.Hosting.IHostedService>().Single();
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            provider.GetRequiredService<LunaLinkOpcUaServer>().IsRunning.Should().BeTrue();
            await using var opc = await OpcClient.ConnectAsync(provider.GetRequiredService<LunaLinkOpcUaServer>().EndpointUrl);
            await opc.BrowseToAsync("LunaLink");
        }
        finally { await hosted.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public void AddLunaLinkOpcUa_WithoutApplicationCallback_Throws()
    {
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        new Action(() => services.AddLunaLinkOpcUa()).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Options_Validate_RejectsUnusableCombinations()
    {
        new Action(() => new LunaLinkOpcUaOptions { AllowAnonymous = false }.Validate()).Should().Throw<InvalidOperationException>();
        new Action(() => new LunaLinkOpcUaOptions { SecurityPolicies = new List<LunaLinkOpcUaSecurity>() }.Validate()).Should().Throw<InvalidOperationException>();
        new Action(() => new LunaLinkOpcUaOptions { EndpointUrl = "http://x" }.Validate()).Should().Throw<ArgumentException>();
        new LunaLinkOpcUaOptions().AllowSecurityNone.Should().BeFalse("None must be enabled explicitly");
    }
}
