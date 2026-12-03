using Google.Protobuf;
using FluentAssertions;
using Org.Eclipse.Tahu.Protobuf;
using Metric = Org.Eclipse.Tahu.Protobuf.Payload.Types.Metric;

namespace LunaLink.Bridge.Mqtt.Tests;

public class SparkplugBridgeTests
{
    private const string NBirth = "spBv1.0/Plant/NBIRTH/node-a";
    private const string NData = "spBv1.0/Plant/NDATA/node-a";
    private const string NDeath = "spBv1.0/Plant/NDEATH/node-a";
    private const string NCmd = "spBv1.0/Plant/NCMD/node-a";

    private static readonly Guid TempId = Guid.NewGuid();
    private static readonly Guid PumpId = Guid.NewGuid();
    private static readonly Guid SetpointId = Guid.NewGuid();
    private static readonly Guid CountsId = Guid.NewGuid();
    private static readonly Guid LabelsId = Guid.NewGuid();

    internal static LunaLinkTagInventory Tag(Guid id, string name, string path, string type, string unit = "",
        bool writable = false, double? low = null, double? high = null, string description = "") =>
        new(id.ToString(), name, description, unit, null, 1, type, 0)
        {
            Path = path, RangeLow = low, RangeHigh = high, Writable = writable
        };

    private static NodeCallback PlantNode() => new()
    {
        Tags =
        [
            Tag(TempId, "Temp", "Plant/Line1/Temp", "Float32", "°C", false, -20, 120, "Oven temperature"),
            Tag(PumpId, "Pump", "Plant/Line1/Pump", "Bool", writable: true),
            Tag(SetpointId, "Setpoint", "Plant/Line1/Setpoint", "Int16", "bar", writable: true),
            Tag(CountsId, "Counts", "Plant/Line1/Counts", "Int64Array"),
            Tag(LabelsId, "Labels", "Plant/Line1/Labels", "StringArray")
        ]
    };

    private static Metric MetricNamed(Payload p, string name) => p.Metrics.Single(m => m.Name == name);

    private static string Prop(Metric m, string key) =>
        m.Properties.Values[m.Properties.Keys.ToList().IndexOf(key)] is { } v
            ? v.ValueCase switch
            {
                Payload.Types.PropertyValue.ValueOneofCase.StringValue => v.StringValue,
                Payload.Types.PropertyValue.ValueOneofCase.DoubleValue => v.DoubleValue.ToString(System.Globalization.CultureInfo.InvariantCulture),
                Payload.Types.PropertyValue.ValueOneofCase.IntValue => v.IntValue.ToString(),
                Payload.Types.PropertyValue.ValueOneofCase.BooleanValue => v.BooleanValue.ToString(),
                _ => ""
            }
            : "";

    [Fact]
    public async Task Birth_CarriesBdSeqRebirthMetricAndTagMetadata()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());

        await broker.WaitForAsync(NBirth);
        var birth = broker.Topic(NBirth).Single().Sparkplug;

        birth.Seq.Should().Be(0);
        MetricNamed(birth, "bdSeq").Datatype.Should().Be((uint)DataType.Int64);
        MetricNamed(birth, "bdSeq").LongValue.Should().Be(0);
        MetricNamed(birth, "Node Control/Rebirth").BooleanValue.Should().BeFalse();

        var temp = MetricNamed(birth, "Plant/Line1/Temp");
        temp.Datatype.Should().Be((uint)DataType.Float);
        Prop(temp, "engUnit").Should().Be("°C");
        Prop(temp, "engLow").Should().Be("-20");
        Prop(temp, "engHigh").Should().Be("120");
        Prop(temp, "documentation").Should().Be("Oven temperature");
        Prop(temp, "writable").Should().Be("False");
        Prop(MetricNamed(birth, "Plant/Line1/Pump"), "writable").Should().Be("True");

        MetricNamed(birth, "Plant/Line1/Pump").Datatype.Should().Be((uint)DataType.Boolean);
        MetricNamed(birth, "Plant/Line1/Setpoint").Datatype.Should().Be((uint)DataType.Int16);
        MetricNamed(birth, "Plant/Line1/Counts").Datatype.Should().Be((uint)DataType.Int64Array);
        MetricNamed(birth, "Plant/Line1/Labels").Datatype.Should().Be((uint)DataType.StringArray);
    }

    [Fact]
    public async Task Data_IsPublishedAsNdataWithIncreasingSeqAndDecodableValues()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        await node.SendAsync((TempId, "Temp", 21.5f, LunaLinkDataType.Float32), (PumpId, "Pump", true, LunaLinkDataType.Bool),
            (SetpointId, "Setpoint", (short)-7, LunaLinkDataType.Int16),
            (CountsId, "Counts", new long[] { 1, -2, 3_000_000_000 }, LunaLinkDataType.Int64Array),
            (LabelsId, "Labels", new[] { "a", "bc" }, LunaLinkDataType.StringArray));
        await Wait.UntilAsync(() => broker.Topic(NData).SelectMany(m => m.Sparkplug.Metrics).Count() >= 5, "five NDATA metrics");
        await node.SendAsync((TempId, "Temp", 22.5f, LunaLinkDataType.Float32));
        await Wait.UntilAsync(() => broker.Topic(NData).SelectMany(m => m.Sparkplug.Metrics).Count() >= 6, "sixth NDATA metric");

        var datas = broker.Topic(NData).Select(m => m.Sparkplug).ToList();
        datas.Select(d => (long)d.Seq).Should().Equal(Enumerable.Range(1, datas.Count).Select(i => (long)i));
        var all = datas.SelectMany(d => d.Metrics).ToList();

        all.First(m => m.Name == "Plant/Line1/Temp").FloatValue.Should().Be(21.5f);
        all.First(m => m.Name == "Plant/Line1/Pump").BooleanValue.Should().BeTrue();
        // Int16 travels as the two's complement of its width.
        all.First(m => m.Name == "Plant/Line1/Setpoint").IntValue.Should().Be(0xFFF9u);
        SparkplugCodec.ReadValue(all.First(m => m.Name == "Plant/Line1/Setpoint"), LunaLinkDataType.Int16).Should().Be((short)-7);
        SparkplugCodec.UnpackInt64(all.First(m => m.Name == "Plant/Line1/Counts").BytesValue.Span)
            .Should().Equal(1, -2, 3_000_000_000);
        SparkplugCodec.UnpackStrings(all.First(m => m.Name == "Plant/Line1/Labels").BytesValue.Span).Should().Equal("a", "bc");
        Prop(all.First(m => m.Name == "Plant/Line1/Temp"), "Quality").Should().Be("192");
        // Metadata is only part of the birth.
        all.First(m => m.Name == "Plant/Line1/Temp").Properties.Keys.Should().NotContain("engUnit");

        // The wrapped application callback saw the same values.
        master.Inner.Points.Should().Contain(p => p.NodeId == "node-a" && p.Point.TagId == TempId);
    }

    [Fact]
    public async Task Seq_WrapsFrom255ToZero()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker, o => o.MaxMetricsPerMessage = 1));
        var ids = Enumerable.Range(0, 300).Select(_ => Guid.NewGuid()).ToArray();
        var callback = new NodeCallback { Tags = ids.Select((id, i) => Tag(id, $"T{i}", $"Wrap/T{i}", "Int32")).ToArray() };
        await using var node = await TestNode.StartAsync(master.Port, "node-a", callback);
        await broker.WaitForAsync(NBirth);

        await node.SendAsync(ids.Select((id, i) => (id, $"T{i}", (object?)i, LunaLinkDataType.Int32)).ToArray());
        await Wait.UntilAsync(() => broker.Topic(NData).Length >= 300, "300 NDATA messages", 20_000);

        var seqs = broker.Topic(NData).Select(m => (int)m.Sparkplug.Seq).ToList();
        var expected = Enumerable.Range(1, 300).Select(i => i & 0xFF).ToList();
        seqs.Should().Equal(expected);
        seqs.Should().Contain(0);
    }

    [Fact]
    public async Task Goodbye_PublishesNdeathWithTheBirthBdSeq()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        await node.DisposeAsync(); // StopAsync sends Goodbye
        await broker.WaitForAsync(NDeath);

        var birthSeq = MetricNamed(broker.Topic(NBirth).Single().Sparkplug, "bdSeq").LongValue;
        var death = broker.Topic(NDeath).Single().Sparkplug;
        MetricNamed(death, "bdSeq").LongValue.Should().Be(birthSeq);
        master.Inner.Disconnects.Should().Contain(d => d.Reason == LunaLinkDisconnectReason.Goodbye);
        // Exactly one NDEATH: the clean MQTT disconnect must not add the will.
        await Task.Delay(500);
        broker.Topic(NDeath).Should().HaveCount(1);
    }

    [Fact]
    public async Task CablePull_PublishesNdeath_AndTheReconnectBirthsWithNextBdSeq()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var proxy = new CableProxy(master.Port);
        await using var node = await TestNode.StartAsync(proxy.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        proxy.CutAll();
        await broker.WaitForAsync(NDeath);

        MetricNamed(broker.Topic(NDeath).First().Sparkplug, "bdSeq").LongValue.Should().Be(0);
        master.Inner.Disconnects.Should().Contain(d => d.Reason != LunaLinkDisconnectReason.Goodbye);

        // The node reconnects through the proxy: a new session with the next bdSeq.
        await broker.WaitForAsync(NBirth, 2, 20_000);
        var rebirth = broker.Topic(NBirth)[1].Sparkplug;
        rebirth.Seq.Should().Be(0);
        MetricNamed(rebirth, "bdSeq").LongValue.Should().Be(1);
        broker.Topic(NBirth)[1].At.Should().BeAfter(broker.Topic(NDeath)[0].At);
    }

    [Fact]
    public async Task BridgeConnectionLoss_TriggersTheBrokerWill_ThenBirthsAgain()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        await broker.KickAsync("lunalink-bridge-node-a");
        await broker.WaitForAsync(NDeath);
        MetricNamed(broker.Topic(NDeath)[0].Sparkplug, "bdSeq").LongValue.Should().Be(0);

        await broker.WaitForAsync(NBirth, 2, 20_000);
        MetricNamed(broker.Topic(NBirth)[1].Sparkplug, "bdSeq").LongValue.Should().Be(1);
    }

    [Fact]
    public async Task Ncmd_WritesWritableTagToTheNode_AndRefusesOthers()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        var callback = PlantNode();
        await using var node = await TestNode.StartAsync(master.Port, "node-a", callback);
        await broker.WaitForAsync(NBirth);

        // Not writable: refused by the bridge, never reaches the node.
        var readOnly = new Payload { Timestamp = SparkplugCodec.NowMs() };
        readOnly.Metrics.Add(new Metric { Name = "Plant/Line1/Temp", Datatype = (uint)DataType.Float, FloatValue = 99f });
        await broker.PublishAsync(NCmd, readOnly.ToByteArray());

        // Writable: two's complement Int16 -12.
        var write = new Payload { Timestamp = SparkplugCodec.NowMs() };
        write.Metrics.Add(new Metric { Name = "Plant/Line1/Setpoint", Datatype = (uint)DataType.Int16, IntValue = 0xFFF4u });
        await broker.PublishAsync(NCmd, write.ToByteArray());

        await Wait.UntilAsync(() => !callback.Writes.IsEmpty, "write reaching the node");
        await Task.Delay(300);
        var writes = callback.Writes.ToArray();
        writes.Should().ContainSingle();
        writes[0].TagId.Should().Be(SetpointId);
        writes[0].Value.Should().Be((short)-12);
    }

    [Fact]
    public async Task Ncmd_RebirthRequest_PublishesNewNbirthWithSameBdSeq()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);
        await node.SendAsync((TempId, "Temp", 30f, LunaLinkDataType.Float32));
        await broker.WaitForAsync(NData);

        var cmd = new Payload { Timestamp = SparkplugCodec.NowMs() };
        cmd.Metrics.Add(new Metric { Name = "Node Control/Rebirth", Datatype = (uint)DataType.Boolean, BooleanValue = true });
        await broker.PublishAsync(NCmd, cmd.ToByteArray());
        await broker.WaitForAsync(NBirth, 2);

        var rebirth = broker.Topic(NBirth)[1].Sparkplug;
        rebirth.Seq.Should().Be(0);
        MetricNamed(rebirth, "bdSeq").LongValue.Should().Be(0);
        // The rebirth carries the last known value.
        MetricNamed(rebirth, "Plant/Line1/Temp").FloatValue.Should().Be(30f);
    }

    // Found with a Sparkplug host outside the test suite: the master also calls OnNodeHelloAsync on every heartbeat
    // (with an empty node name), and each call used to trigger a browse and a new NBIRTH.
    [Fact]
    public async Task Heartbeat_DoesNotTriggerARebirth()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        for (var i = 0; i < 3; i++)
            await master.Bridge.OnNodeHelloAsync("node-a", "", "127.0.0.1:1", CancellationToken.None);
        await node.SendAsync((TempId, "Temp", 31f, LunaLinkDataType.Float32));
        await broker.WaitForAsync(NData);
        await Task.Delay(500);

        broker.Topic(NBirth).Should().ContainSingle();
    }

    [Fact]
    public async Task UnknownTag_IsIntroducedByANewBirth()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        var extra = Guid.NewGuid();
        await node.SendAsync((extra, "Extra", 5, LunaLinkDataType.Int32));
        await broker.WaitForAsync(NBirth, 2);

        var rebirth = broker.Topic(NBirth)[1].Sparkplug;
        MetricNamed(rebirth, "Extra").IntValue.Should().Be(5);
    }

    [Fact]
    public async Task HostApplication_BirthWaitsForStateOnline()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker, o => o.HostApplicationId = "scada"));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", PlantNode());

        await Task.Delay(1500);
        broker.Topic(NBirth).Should().BeEmpty("the primary host is not online yet");

        await broker.PublishAsync("spBv1.0/STATE/scada", System.Text.Encoding.UTF8.GetBytes("{\"online\":true,\"timestamp\":1}"), retain: true);
        await broker.WaitForAsync(NBirth);

        // A host that goes away and comes back gets a fresh birth.
        await broker.PublishAsync("spBv1.0/STATE/scada", System.Text.Encoding.UTF8.GetBytes("{\"online\":false,\"timestamp\":2}"), retain: true);
        await Task.Delay(300);
        await broker.PublishAsync("spBv1.0/STATE/scada", System.Text.Encoding.UTF8.GetBytes("{\"online\":true,\"timestamp\":3}"), retain: true);
        await broker.WaitForAsync(NBirth, 2);
    }

    [Fact]
    public async Task ServerReplacedNotification_DoesNotKillTheLiveEdgeNode()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Sparkplug(broker));
        await using var first = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await broker.WaitForAsync(NBirth);

        // A second connection with the same NodeId replaces the first one.
        await using var second = await TestNode.StartAsync(master.Port, "node-a", PlantNode());
        await Wait.UntilAsync(() => master.Inner.Hellos.Count >= 2, "second hello");
        await Task.Delay(1000);

        broker.Topic(NDeath).Should().BeEmpty("the node is still connected through its newer connection");
        await second.SendAsync((TempId, "Temp", 1f, LunaLinkDataType.Float32));
        await broker.WaitForAsync(NData);
    }
}
