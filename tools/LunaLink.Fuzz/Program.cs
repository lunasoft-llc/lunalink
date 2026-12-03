using LunaLink;
using MessagePack;
using SharpFuzz;

// Fuzz harness for everything a LunaLink master or node decodes from the network.
//
//   lunalink-fuzz libfuzzer            run under libFuzzer (SharpFuzz libfuzzer-dotnet driver)
//   lunalink-fuzz afl                  run under AFL++ (SharpFuzz out-of-process mode)
//   lunalink-fuzz corpus <dir>         replay every file of a corpus once (CI regression run)
//   lunalink-fuzz random <seconds>     mutate the corpus seeds in-process for a while (smoke run without a fuzzer)
//
// A crash means an exception other than the documented decode failures escaped, or the decoder hung.

var mode = args.FirstOrDefault() ?? "random";
switch (mode)
{
    case "libfuzzer":
        Fuzzer.LibFuzzer.Run(span => Target.Run(span.ToArray()));
        return 0;
    case "afl":
        Fuzzer.OutOfProcess.Run(stream =>
        {
            using var ms = new MemoryStream();
            stream.CopyTo(ms);
            Target.Run(ms.ToArray());
        });
        return 0;
    case "corpus":
    {
        var dir = args.Length > 1 ? args[1] : Path.Combine(AppContext.BaseDirectory, "corpus");
        var files = Directory.GetFiles(dir, "*", SearchOption.AllDirectories);
        foreach (var file in files) Target.Run(File.ReadAllBytes(file));
        Console.WriteLine($"Replayed {files.Length} corpus inputs without a crash.");
        return 0;
    }
    case "seeds":
    {
        var dir = args.Length > 1 ? args[1] : "corpus";
        Directory.CreateDirectory(dir);
        var i = 0;
        foreach (var seed in Seeds.All()) File.WriteAllBytes(Path.Combine(dir, $"seed-{i++:D3}"), seed);
        Console.WriteLine($"Wrote {i} seeds to {dir}.");
        return 0;
    }
    case "random":
    {
        var seconds = args.Length > 1 ? int.Parse(args[1]) : 30;
        var random = new Random(args.Length > 2 ? int.Parse(args[2]) : Environment.TickCount);
        var seeds = Seeds.All().ToList();
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        long runs = 0;
        while (DateTime.UtcNow < deadline)
        {
            var input = (byte[])seeds[random.Next(seeds.Count)].Clone();
            Mutate(input, random, out var mutated);
            Target.Run(mutated);
            runs++;
        }
        Console.WriteLine($"{runs} random inputs in {seconds} s without a crash.");
        return 0;
    }
    default:
        Console.Error.WriteLine("Usage: lunalink-fuzz libfuzzer | afl | corpus <dir> | seeds <dir> | random <seconds> [seed]");
        return 2;
}

static void Mutate(byte[] input, Random random, out byte[] result)
{
    var list = input.ToList();
    var steps = 1 + random.Next(8);
    for (var s = 0; s < steps; s++)
    {
        switch (random.Next(4))
        {
            case 0 when list.Count > 0: list[random.Next(list.Count)] = (byte)random.Next(256); break;
            case 1: list.Insert(random.Next(list.Count + 1), (byte)random.Next(256)); break;
            case 2 when list.Count > 0: list.RemoveAt(random.Next(list.Count)); break;
            default:
                if (list.Count > 0) list[random.Next(list.Count)] ^= (byte)(1 << random.Next(8));
                break;
        }
    }
    result = list.ToArray();
}

internal static class Target
{
    /// <summary>Decodes the input as a stream of frames, the way a connection reader does.</summary>
    public static void Run(byte[] data)
    {
        if (data.Length == 0) return;
        // First byte picks the negotiated container; the rest is the byte stream.
        var lz4Block = (data[0] & 1) != 0;
        var span = data.AsSpan(1);
        while (span.Length >= LunaLinkFrame.HeaderSize)
        {
            if (!LunaLinkFrame.TryReadHeader(span, out _, out var version, out var type, out var flags, out _, out var len)) return;
            if (len > LunaLinkFrame.MaxPayloadSize || span.Length < LunaLinkFrame.HeaderSize + len + 2) return;
            var payload = span.Slice(LunaLinkFrame.HeaderSize, (int)len).ToArray();
            LunaLinkFrame.ValidateCrc(span[..(LunaLinkFrame.HeaderSize + (int)len + 2)], (int)len);
            var frame = LunaLinkFrame.FromBuffer(span[..LunaLinkFrame.HeaderSize], payload);
            if (version == LunaLinkFrame.ProtocolVersion) Decode(frame.MessageType, payload, flags, lz4Block);
            span = span[(LunaLinkFrame.HeaderSize + (int)len + 2)..];
        }
    }

    private static void Decode(LunaLinkMessageType type, byte[] payload, LunaLinkFlags flags, bool lz4Block)
    {
        try
        {
            switch (type)
            {
                case LunaLinkMessageType.Hello: Get<HelloMessage>(); break;
                case LunaLinkMessageType.HelloAck: Get<HelloAckMessage>(); break;
                case LunaLinkMessageType.TagDelta:
                    var delta = Get<TagDeltaMessage>();
                    foreach (var item in delta.Deltas ?? [])
                        Value(item);
                    foreach (var ev in delta.Events ?? [])
                        LunaLinkEvent.FromWire(ev);
                    break;
                case LunaLinkMessageType.TagDeltaAck: Get<TagDeltaAckMessage>(); break;
                case LunaLinkMessageType.TagWriteCmd:
                    var cmd = Get<TagWriteCmdMessage>();
                    Value(new TagDeltaItem { ValueBytes = cmd.ValueBytes, DataType = cmd.DataType, TagId = cmd.TagId });
                    break;
                case LunaLinkMessageType.TagWriteAck: Get<TagWriteAckMessage>(); break;
                case LunaLinkMessageType.Heartbeat: Get<HeartbeatMessage>(); break;
                case LunaLinkMessageType.HeartbeatAck: Get<HeartbeatAckMessage>(); break;
                case LunaLinkMessageType.SnapshotReq: Get<SnapshotReqMessage>(); break;
                case LunaLinkMessageType.SnapshotResp:
                    foreach (var item in Get<SnapshotRespMessage>().Tags ?? []) Value(item);
                    break;
                case LunaLinkMessageType.Subscribe: Get<SubscribeMessage>(); break;
                case LunaLinkMessageType.Error: Get<ErrorMessage>(); break;
                case LunaLinkMessageType.Ping: Get<PingMessage>(); break;
                case LunaLinkMessageType.Pong: Get<PongMessage>(); break;
                case LunaLinkMessageType.Ack: Get<AckMessage>(); break;
                case LunaLinkMessageType.HistoryBatch:
                    foreach (var item in Get<HistoryBatchMessage>().Samples ?? []) Value(item);
                    break;
                case LunaLinkMessageType.HistoryBatchAck: Get<HistoryBatchAckMessage>(); break;
                case LunaLinkMessageType.Goodbye: Get<GoodbyeMessage>(); break;
                case LunaLinkMessageType.BrowseReq: Get<BrowseReqMessage>(); break;
                case LunaLinkMessageType.BrowseResp: Get<BrowseRespMessage>(); break;
                case LunaLinkMessageType.EventAck: Get<EventAckMessage>(); break;
            }
        }
        catch (Exception ex) when (IsExpected(ex)) { }

        T Get<T>() => LunaLinkSerializer.Deserialize<T>(payload, flags, lz4Block);
    }

    private static void Value(TagDeltaItem item)
    {
        try
        {
            if (item.TagId is { Length: 16 }) LunaLinkSerializer.BytesToGuid(item.TagId);
            LunaLinkValueEncoder.Decode(item.ValueBytes ?? [], (LunaLinkDataType)item.DataType);
        }
        catch (Exception ex) when (IsExpected(ex)) { }
    }

    /// <summary>The documented ways a decoder reports bad input. Anything else is a bug.</summary>
    public static bool IsExpected(Exception ex) => ex is MessagePackSerializationException or InvalidDataException
        or ArgumentException or FormatException or OverflowException or EndOfStreamException or InvalidOperationException;
}

internal static class Seeds
{
    private static byte[] Frame<T>(LunaLinkMessageType type, T message, bool lz4Block, bool compress = false)
    {
        var (payload, flags) = LunaLinkSerializer.Serialize(message,
            new LunaLinkPeerCapabilities(true, LunaLinkFrame.MaxPayloadSize) { Lz4Block = lz4Block });
        if (compress && (flags & LunaLinkFlags.Compressed) == 0)
        {
            payload = lz4Block ? LunaLinkSerializer.EncodeLz4Block(payload) : K4os.Compression.LZ4.LZ4Pickler.Pickle(payload);
            flags |= LunaLinkFlags.Compressed;
        }
        var frame = new LunaLinkFrame { MagicBytes = LunaLinkFrame.Magic, Version = 1, MessageType = type, Flags = flags, SequenceNumber = 1, Payload = payload };
        var bytes = new byte[frame.TotalSize];
        frame.WriteTo(bytes);
        return bytes;
    }

    private static TagDeltaItem Item(LunaLinkDataType type, object value) => new()
    {
        TagId = Guid.NewGuid().ToByteArray(), ValueBytes = LunaLinkValueEncoder.Encode(value, type), DataType = (byte)type, Quality = 1, TimestampMs = 1, TagName = "T"
    };

    public static IEnumerable<byte[]> All()
    {
        foreach (var lz4 in new[] { false, true })
        {
            var prefix = new[] { (byte)(lz4 ? 1 : 0) };
            var delta = new TagDeltaMessage
            {
                NodeSequence = 42,
                Deltas =
                [
                    Item(LunaLinkDataType.Float32, 21.5f), Item(LunaLinkDataType.Int32, 7), Item(LunaLinkDataType.String, "text"),
                    Item(LunaLinkDataType.Float64Array, new[] { 1.0, 2.0 }), Item(LunaLinkDataType.StringArray, new[] { "a", "b" }),
                    Item(LunaLinkDataType.Blob, new byte[] { 1, 2, 3 })
                ],
                Events = [LunaLinkEvent.Create(500, "seed event").ToWire()]
            };
            yield return [.. prefix, .. Frame(LunaLinkMessageType.Hello, new HelloMessage { NodeId = "n", Capabilities = ["caps-v1", "window=8"] }, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.TagDelta, delta, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.TagDelta, delta, lz4, compress: true)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.HelloAck, new HelloAckMessage { Accepted = true, Capabilities = ["caps-v1"], SupportedVersions = [1] }, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.TagWriteCmd, new TagWriteCmdMessage { TagId = Guid.NewGuid().ToByteArray(), ValueBytes = [1, 0, 0, 0], DataType = 2, CommandId = "c" }, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.Heartbeat, new HeartbeatMessage { TimestampMs = 1, Tags = [new LunaLinkTagInventory("id", "n", "d", "u", null, 1, "Int32", 0) { Path = "P" }] }, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.BrowseResp, new BrowseRespMessage { RequestId = "r", Tags = [new LunaLinkTagInventory("id", "n", "d", "u", null, 1, "Int32", 0)] }, lz4)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.HistoryBatch, new HistoryBatchMessage { BatchId = "b", Samples = delta.Deltas }, lz4, compress: true)];
            yield return [.. prefix, .. Frame(LunaLinkMessageType.Error, new ErrorMessage { Code = 4, Message = "x" }, lz4),
                          .. Frame(LunaLinkMessageType.Ping, new PingMessage { TimestampMs = 1 }, lz4)];
        }
    }
}
