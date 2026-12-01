using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;

namespace LunaLink.Tests;

public sealed class CapabilitiesTests
{
    [Fact]
    public void Negotiate_WithoutRestrictions_KeepsDefaultsAndAdvertisesSupport()
    {
        LunaLinkCapabilities.TryNegotiate(["tag-delta", "heartbeat"], out var caps, out var accepted, out _)
            .Should().BeTrue();

        caps.Should().Be(LunaLinkPeerCapabilities.Default);
        accepted.Should().Equal(LunaLinkCapabilities.NegotiationV1);
    }

    [Fact]
    public void Negotiate_AppliesNoCompressionAndMostRestrictivePayloadLimit()
    {
        LunaLinkCapabilities.TryNegotiate(
                ["NO-COMPRESSION", "max-payload=4096", "max-payload=2048", "future-token"],
                out var caps, out var accepted, out _)
            .Should().BeTrue();

        caps.Should().Be(new LunaLinkPeerCapabilities(false, 2048));
        accepted.Should().Equal(LunaLinkCapabilities.NegotiationV1, LunaLinkCapabilities.NoCompression, "max-payload=2048");
    }

    [Fact]
    public void Negotiate_ClampsPayloadLimitToProtocolMaximum()
    {
        LunaLinkCapabilities.TryNegotiate(["max-payload=999999999"], out var caps, out var accepted, out _)
            .Should().BeTrue();

        caps.MaxPayloadBytes.Should().Be(LunaLinkFrame.MaxPayloadSize);
        accepted.Should().Contain(LunaLinkCapabilities.MaxPayload(LunaLinkFrame.MaxPayloadSize));
    }

    [Theory]
    [InlineData("max-payload=511")]
    [InlineData("max-payload=")]
    [InlineData("max-payload=1e3")]
    [InlineData("max-payload= 1024")]
    public void Negotiate_RejectsInvalidPayloadLimit(string token)
    {
        LunaLinkCapabilities.TryNegotiate([token], out _, out _, out var error).Should().BeFalse();
        error.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public void Chunk_KeepsEveryEncodedMessageWithinLimit()
    {
        var items = Enumerable.Range(0, 500).Select(i => new TagDeltaItem
        {
            TagId = Guid.NewGuid().ToByteArray(),
            ValueBytes = new byte[i % 50],
            TagName = new string('x', i % 30),
            TimestampMs = long.MaxValue,
            DataType = (byte)LunaLinkDataType.String
        }).ToList();

        var chunks = LunaLinkChunker.Chunk(items, 512, out var skipped);

        skipped.Should().Be(0);
        chunks.Sum(c => c.Length).Should().Be(500);
        foreach (var chunk in chunks)
        {
            var worstCase = new TagDeltaMessage
            {
                Deltas = chunk, BatchTimestampMs = long.MaxValue, NodeSequence = long.MaxValue, IsResyncBaseline = true
            };
            MessagePack.MessagePackSerializer.Serialize(worstCase).Length.Should().BeLessThanOrEqualTo(512);
        }
    }

    [Fact]
    public void Chunk_SkipsItemsThatCanNeverFit()
    {
        TagDeltaItem[] items = [new() { TagId = new byte[16], ValueBytes = new byte[1000] }, new() { TagId = new byte[16] }];

        var chunks = LunaLinkChunker.Chunk(items, 512, out var skipped);

        skipped.Should().Be(1);
        chunks.Should().ContainSingle().Which.Should().ContainSingle();
    }

    [Fact]
    public async Task Connection_RefusesPayloadAboveNegotiatedLimit()
    {
        await using var conn = new LunaLinkConnection(new MemoryStream(), "test", NullLogger.Instance)
        {
            PeerCapabilities = new LunaLinkPeerCapabilities(true, 512)
        };

        var send = () => conn.SendAsync(conn.BuildFrame(LunaLinkMessageType.TagDelta, new byte[513]));

        await send.Should().ThrowAsync<LunaLinkPayloadTooLargeException>();
    }

    [Fact]
    public void BuildMessageFrame_DoesNotCompressForPeerWithoutCompression()
    {
        var conn = new LunaLinkConnection(new MemoryStream(), "test", NullLogger.Instance)
        {
            PeerCapabilities = new LunaLinkPeerCapabilities(false, LunaLinkFrame.MaxPayloadSize)
        };
        var large = new SnapshotRespMessage
        {
            Tags = Enumerable.Range(0, 100).Select(_ => new TagDeltaItem { TagId = new byte[16] }).ToArray()
        };

        conn.BuildMessageFrame(LunaLinkMessageType.SnapshotResp, large).IsCompressed.Should().BeFalse();
    }

    [Fact]
    public void NodeCapabilities_IncludeRestrictionsOnlyWhenConfigured()
    {
        LunaLinkCapabilities.BuildNodeCapabilities(new LunaLinkOptions())
            .Should().NotContain(t => t == LunaLinkCapabilities.NoCompression || t.StartsWith(LunaLinkCapabilities.MaxPayloadPrefix));

        LunaLinkCapabilities.BuildNodeCapabilities(new LunaLinkOptions { AcceptCompressedFrames = false, MaxReceivePayloadBytes = 2048 })
            .Should().Contain([LunaLinkCapabilities.NoCompression, "max-payload=2048"]);
    }

    [Fact]
    public void HelloAck_WithoutCapabilitiesField_DecodesAsEmpty()
    {
        // A master without negotiation support sends a 5-element HelloAck.
        var legacy = MessagePack.MessagePackSerializer.Serialize(new object?[] { "node-a", 0L, 5, true, null });

        LunaLinkSerializer.Deserialize<HelloAckMessage>(legacy, LunaLinkFlags.None).Capabilities.Should().BeEmpty();
    }
}
