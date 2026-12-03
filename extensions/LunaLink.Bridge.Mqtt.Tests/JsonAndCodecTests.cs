using Google.Protobuf;
using System.Text.Json;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Org.Eclipse.Tahu.Protobuf;
using Metric = Org.Eclipse.Tahu.Protobuf.Payload.Types.Metric;

namespace LunaLink.Bridge.Mqtt.Tests;

public class JsonBridgeTests
{
    [Fact]
    public async Task Json_PublishesOneTopicPerTagWithValueUnitAndQuality()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Json(broker, o => o.Retain = true));
        var tempId = Guid.NewGuid();
        var callback = new NodeCallback
        {
            Tags = [SparkplugBridgeTests.Tag(tempId, "Temp", "Plant/Line1/Temp", "Float32", "°C")]
        };
        var node = await TestNode.StartAsync(master.Port, "node-a", callback);
        await broker.WaitForAsync("lunalink/$bridge/status");
        // Let the background browse finish so the topic uses the tag path.
        await Wait.UntilAsync(() => broker.Topic("lunalink/node-a/$status").Length >= 1, "node status");
        await Task.Delay(500);

        await node.SendAsync((tempId, "Temp", 21.5f, LunaLinkDataType.Float32));
        await broker.WaitForAsync("lunalink/node-a/Plant/Line1/Temp");

        using var doc = JsonDocument.Parse(broker.Topic("lunalink/node-a/Plant/Line1/Temp")[0].Bytes);
        doc.RootElement.GetProperty("value").GetDouble().Should().Be(21.5);
        doc.RootElement.GetProperty("quality").GetString().Should().Be("Good");
        doc.RootElement.GetProperty("unit").GetString().Should().Be("°C");
        doc.RootElement.GetProperty("dataType").GetString().Should().Be("Float32");
        doc.RootElement.GetProperty("tagId").GetGuid().Should().Be(tempId);

        JsonDocument.Parse(broker.Topic("lunalink/node-a/$status")[0].Bytes).RootElement.GetProperty("online").GetBoolean().Should().BeTrue();

        await node.DisposeAsync();
        await Wait.UntilAsync(() => broker.Topic("lunalink/node-a/$status").Length >= 2, "offline status");
        var offline = JsonDocument.Parse(broker.Topic("lunalink/node-a/$status")[1].Bytes).RootElement;
        offline.GetProperty("online").GetBoolean().Should().BeFalse();
        offline.GetProperty("reason").GetString().Should().Be("Goodbye");
    }

    [Fact]
    public async Task Json_UsesTagNameOrIdWhenNodeCannotBeBrowsed()
    {
        await using var broker = await TestBroker.StartAsync();
        await using var master = await TestMaster.StartAsync(Bridges.Json(broker, o => o.TopicPrefix = "site"));
        await using var node = await TestNode.StartAsync(master.Port, "node-a", new NodeCallback());
        var id = Guid.NewGuid();

        await node.SendAsync((id, "Flow", 3, LunaLinkDataType.Int32));
        await broker.WaitForAsync("site/node-a/Flow");
    }
}

public class CodecAndDecoratorTests
{
    [Fact]
    public void Codec_RoundTripsScalarsAndArrays()
    {
        foreach (var (type, value) in new (LunaLinkDataType, object)[]
        {
            (LunaLinkDataType.Bool, true), (LunaLinkDataType.Int16, (short)-32768), (LunaLinkDataType.UInt16, (ushort)65535),
            (LunaLinkDataType.Int32, int.MinValue), (LunaLinkDataType.UInt32, uint.MaxValue), (LunaLinkDataType.Float32, 1.25f),
            (LunaLinkDataType.Float64, Math.PI), (LunaLinkDataType.String, "héllo"),
            (LunaLinkDataType.Int64Array, new long[] { long.MinValue, 0, long.MaxValue }),
            (LunaLinkDataType.Float64Array, new[] { 1.5, -2.5 }), (LunaLinkDataType.StringArray, new[] { "x", "", "yz" }),
            (LunaLinkDataType.Blob, new byte[] { 1, 2, 3 })
        })
        {
            var m = new Metric();
            SparkplugCodec.SetValue(m, type, value);
            var wire = Metric.Parser.ParseFrom(m.ToByteArray());
            SparkplugCodec.ReadValue(wire, type).Should().BeEquivalentTo(value, $"type {type}");
        }
    }

    [Fact]
    public void Codec_NullValueIsMarkedNull()
    {
        var m = new Metric();
        SparkplugCodec.SetValue(m, LunaLinkDataType.Float32, null);
        m.IsNull.Should().BeTrue();
        SparkplugCodec.ReadValue(m, LunaLinkDataType.Float32).Should().BeNull();
    }

    [Fact]
    public void EdgeNodeId_ReplacesIllegalCharacters()
    {
        new LunaLinkMqttBridgeOptions().EdgeNodeId("plant/a b#1+").Should().Be("plant_a_b_1_");
        new LunaLinkMqttBridgeOptions { EdgeNodeIdFactory = n => "edge-" + n }.EdgeNodeId("x").Should().Be("edge-x");
    }

    [Fact]
    public void Options_RejectIllegalGroupId()
    {
        var o = new LunaLinkMqttBridgeOptions { Mode = LunaLinkMqttMode.SparkplugB, GroupId = "a/b" };
        var act = () => new LunaLinkMqttBridge(new RecordingServerCallback(),
            new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance), Microsoft.Extensions.Options.Options.Create(o));
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task Decorator_ForwardsEveryCallToTheWrappedCallback()
    {
        var inner = new RecordingServerCallback();
        var bridge = new LunaLinkMqttBridge(inner, new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance),
            Microsoft.Extensions.Options.Options.Create(new LunaLinkMqttBridgeOptions()));
        var point = new LunaLinkDataPoint(Guid.NewGuid(), "t", 1, LunaLinkQuality.Good, DateTimeOffset.UtcNow, LunaLinkDataType.Int32);

        await bridge.OnNodeHelloAsync("n", "N", "x", CancellationToken.None);
        await bridge.ProcessBatchAsync("n", 1, [point], CancellationToken.None);
        await bridge.OnNodeDisconnectedAsync("n", LunaLinkDisconnectReason.Goodbye, CancellationToken.None);

        inner.Hellos.Should().ContainSingle();
        inner.Points.Should().ContainSingle();
        inner.Disconnects.Should().ContainSingle(d => d.Reason == LunaLinkDisconnectReason.Goodbye);
    }

    [Fact]
    public async Task DependencyInjection_PutsTheBridgeInFrontOfTheApplicationCallback()
    {
        var inner = new RecordingServerCallback();
        var services = new ServiceCollection();
        services.AddSingleton(new LunaLinkNodeTracker(NullLogger<LunaLinkNodeTracker>.Instance));
        services.AddSingleton<ILunaLinkServerCallback>(inner);
        services.AddLunaLinkMqttBridge(o => { o.Host = "127.0.0.1"; o.Port = 1; o.Mode = LunaLinkMqttMode.Json; });
        await using var provider = services.BuildServiceProvider();

        var callback = provider.GetRequiredService<ILunaLinkServerCallback>();
        callback.Should().BeOfType<LunaLinkMqttBridge>().Which.Should().BeSameAs(provider.GetRequiredService<LunaLinkMqttBridge>());
        provider.GetServices<IHostedService>().Should().ContainSingle(s => s is LunaLinkMqttBridgeHostedService);

        await callback.OnNodeHelloAsync("n", "N", "x", CancellationToken.None);
        inner.Hellos.Should().ContainSingle();
    }
}
