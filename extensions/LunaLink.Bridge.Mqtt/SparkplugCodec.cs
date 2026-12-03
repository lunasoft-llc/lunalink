using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using Org.Eclipse.Tahu.Protobuf;
using Metric = Org.Eclipse.Tahu.Protobuf.Payload.Types.Metric;
using PropertySet = Org.Eclipse.Tahu.Protobuf.Payload.Types.PropertySet;
using PropertyValue = Org.Eclipse.Tahu.Protobuf.Payload.Types.PropertyValue;

namespace LunaLink.Bridge.Mqtt;

/// <summary>Maps LunaLink values to Sparkplug B metrics and back.</summary>
/// <remarks>
/// Encoding follows the Sparkplug B payload definition: Int16 and Int32 travel in <c>int_value</c> as the two's
/// complement of their width, Int64 style values in <c>long_value</c>, arrays in <c>bytes_value</c> (little endian,
/// strings null terminated).
/// </remarks>
public static class SparkplugCodec
{
    public const string Namespace = "spBv1.0";
    public const string BdSeqMetric = "bdSeq";
    public const string RebirthMetric = "Node Control/Rebirth";

    /// <summary>OPC UA style quality codes used by the Sparkplug <c>Quality</c> property.</summary>
    public static uint QualityCode(LunaLinkQuality quality) => quality switch
    {
        LunaLinkQuality.Good => 192,
        LunaLinkQuality.Uncertain => 64,
        _ => 0
    };

    public static DataType ToSparkplugType(LunaLinkDataType type) => type switch
    {
        LunaLinkDataType.Bool => DataType.Boolean,
        LunaLinkDataType.Int16 => DataType.Int16,
        LunaLinkDataType.UInt16 => DataType.Uint16,
        LunaLinkDataType.Int32 => DataType.Int32,
        LunaLinkDataType.UInt32 => DataType.Uint32,
        LunaLinkDataType.Float32 => DataType.Float,
        LunaLinkDataType.Float64 => DataType.Double,
        LunaLinkDataType.Int64Array => DataType.Int64Array,
        LunaLinkDataType.Float64Array => DataType.DoubleArray,
        LunaLinkDataType.StringArray => DataType.StringArray,
        LunaLinkDataType.Blob => DataType.Bytes,
        _ => DataType.String
    };

    /// <summary>Fills the datatype and value of <paramref name="metric"/>. A null or unconvertible value sets <c>is_null</c>.</summary>
    public static void SetValue(Metric metric, LunaLinkDataType type, object? value)
    {
        metric.Datatype = (uint)ToSparkplugType(type);
        if (value is JsonElement je) value = UnboxJson(je, type);
        if (value == null) { metric.IsNull = true; return; }
        try
        {
            switch (type)
            {
                case LunaLinkDataType.Bool: metric.BooleanValue = Convert.ToBoolean(value); break;
                case LunaLinkDataType.Int16: metric.IntValue = unchecked((ushort)Convert.ToInt16(value)); break;
                case LunaLinkDataType.UInt16: metric.IntValue = Convert.ToUInt16(value); break;
                case LunaLinkDataType.Int32: metric.IntValue = unchecked((uint)Convert.ToInt32(value)); break;
                case LunaLinkDataType.UInt32: metric.IntValue = Convert.ToUInt32(value); break;
                case LunaLinkDataType.Float32: metric.FloatValue = Convert.ToSingle(value); break;
                case LunaLinkDataType.Float64: metric.DoubleValue = Convert.ToDouble(value); break;
                case LunaLinkDataType.Int64Array: metric.BytesValue = Google.Protobuf.ByteString.CopyFrom(PackInt64(AsSequence(value, Convert.ToInt64))); break;
                case LunaLinkDataType.Float64Array: metric.BytesValue = Google.Protobuf.ByteString.CopyFrom(PackDouble(AsSequence(value, Convert.ToDouble))); break;
                case LunaLinkDataType.StringArray: metric.BytesValue = Google.Protobuf.ByteString.CopyFrom(PackStrings(AsSequence(value, v => v?.ToString() ?? ""))); break;
                case LunaLinkDataType.Blob: metric.BytesValue = Google.Protobuf.ByteString.CopyFrom(AsBytes(value)); break;
                default: metric.StringValue = value.ToString() ?? ""; break;
            }
        }
        catch (Exception ex) when (ex is InvalidCastException or FormatException or OverflowException or ArgumentException)
        {
            metric.ClearValue();
            metric.IsNull = true;
        }
    }

    /// <summary>Reads the value of a metric as the CLR type LunaLink expects for <paramref name="type"/>.</summary>
    public static object? ReadValue(Metric metric, LunaLinkDataType type)
    {
        if (metric.IsNull) return null;
        switch (type)
        {
            case LunaLinkDataType.Bool:
                return metric.ValueCase switch
                {
                    Metric.ValueOneofCase.BooleanValue => metric.BooleanValue,
                    Metric.ValueOneofCase.IntValue => metric.IntValue != 0,
                    Metric.ValueOneofCase.LongValue => metric.LongValue != 0,
                    Metric.ValueOneofCase.StringValue => bool.Parse(metric.StringValue),
                    _ => throw new InvalidCastException("not a boolean")
                };
            case LunaLinkDataType.Int16: return unchecked((short)(ushort)ReadInteger(metric));
            case LunaLinkDataType.UInt16: return checked((ushort)ReadInteger(metric));
            case LunaLinkDataType.Int32: return unchecked((int)(uint)ReadInteger(metric));
            case LunaLinkDataType.UInt32: return checked((uint)ReadInteger(metric));
            case LunaLinkDataType.Float32:
                return metric.ValueCase switch
                {
                    Metric.ValueOneofCase.FloatValue => metric.FloatValue,
                    Metric.ValueOneofCase.DoubleValue => (float)metric.DoubleValue,
                    _ => (float)ReadInteger(metric)
                };
            case LunaLinkDataType.Float64:
                return metric.ValueCase switch
                {
                    Metric.ValueOneofCase.FloatValue => (double)metric.FloatValue,
                    Metric.ValueOneofCase.DoubleValue => metric.DoubleValue,
                    _ => (double)ReadInteger(metric)
                };
            case LunaLinkDataType.Int64Array: return UnpackInt64(metric.BytesValue.Span);
            case LunaLinkDataType.Float64Array: return UnpackDouble(metric.BytesValue.Span);
            case LunaLinkDataType.StringArray: return UnpackStrings(metric.BytesValue.Span);
            case LunaLinkDataType.Blob: return metric.BytesValue.ToByteArray();
            default:
                return metric.ValueCase == Metric.ValueOneofCase.StringValue ? metric.StringValue : throw new InvalidCastException("not a string");
        }
    }

    private static long ReadInteger(Metric metric) => metric.ValueCase switch
    {
        Metric.ValueOneofCase.IntValue => metric.IntValue,
        Metric.ValueOneofCase.LongValue => unchecked((long)metric.LongValue),
        Metric.ValueOneofCase.FloatValue => (long)metric.FloatValue,
        Metric.ValueOneofCase.DoubleValue => (long)metric.DoubleValue,
        _ => throw new InvalidCastException("not a number")
    };

    internal static PropertySet BuildBirthProperties(TagMeta tag)
    {
        var set = new PropertySet();
        AddProp(set, "Quality", DataType.Int32, v => v.IntValue = QualityCode(tag.Quality));
        if (tag.Unit != null) AddProp(set, "engUnit", DataType.String, v => v.StringValue = tag.Unit);
        if (tag.RangeLow is { } lo) AddProp(set, "engLow", DataType.Double, v => v.DoubleValue = lo);
        if (tag.RangeHigh is { } hi) AddProp(set, "engHigh", DataType.Double, v => v.DoubleValue = hi);
        if (tag.Description != null) AddProp(set, "documentation", DataType.String, v => v.StringValue = tag.Description);
        AddProp(set, "writable", DataType.Boolean, v => v.BooleanValue = tag.Writable);
        return set;
    }

    public static PropertySet BuildDataProperties(LunaLinkQuality quality)
    {
        var set = new PropertySet();
        AddProp(set, "Quality", DataType.Int32, v => v.IntValue = QualityCode(quality));
        return set;
    }

    private static void AddProp(PropertySet set, string key, DataType type, Action<PropertyValue> fill)
    {
        var v = new PropertyValue { Type = (uint)type };
        fill(v);
        set.Keys.Add(key);
        set.Values.Add(v);
    }

    private static object? UnboxJson(JsonElement je, LunaLinkDataType type) => type switch
    {
        LunaLinkDataType.Bool => je.ValueKind == JsonValueKind.True || (je.ValueKind == JsonValueKind.Number && je.GetDouble() != 0),
        LunaLinkDataType.Int16 or LunaLinkDataType.UInt16 or LunaLinkDataType.Int32 or LunaLinkDataType.UInt32 => je.GetInt64(),
        LunaLinkDataType.Float32 or LunaLinkDataType.Float64 => je.GetDouble(),
        LunaLinkDataType.Int64Array => je.EnumerateArray().Select(e => e.GetInt64()).ToArray(),
        LunaLinkDataType.Float64Array => je.EnumerateArray().Select(e => e.GetDouble()).ToArray(),
        LunaLinkDataType.StringArray => je.EnumerateArray().Select(e => e.ToString()).ToArray(),
        _ => je.ValueKind == JsonValueKind.Null ? null : je.ToString()
    };

    private static T[] AsSequence<T>(object value, Func<object?, T> convert)
    {
        if (value is T[] typed) return typed;
        if (value is System.Collections.IEnumerable seq and not string)
            return seq.Cast<object?>().Select(convert).ToArray();
        throw new ArgumentException("not an array");
    }

    private static byte[] AsBytes(object value) => value switch
    {
        byte[] b => b,
        ReadOnlyMemory<byte> m => m.ToArray(),
        string s => Convert.FromBase64String(s),
        _ => throw new ArgumentException("not bytes")
    };

    public static byte[] PackInt64(long[] values)
    {
        var buf = new byte[values.Length * 8];
        for (var i = 0; i < values.Length; i++) BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(i * 8), values[i]);
        return buf;
    }

    public static byte[] PackDouble(double[] values)
    {
        var buf = new byte[values.Length * 8];
        for (var i = 0; i < values.Length; i++) BinaryPrimitives.WriteDoubleLittleEndian(buf.AsSpan(i * 8), values[i]);
        return buf;
    }

    public static byte[] PackStrings(string[] values)
    {
        using var ms = new MemoryStream();
        foreach (var s in values)
        {
            ms.Write(Encoding.UTF8.GetBytes(s));
            ms.WriteByte(0);
        }
        return ms.ToArray();
    }

    public static long[] UnpackInt64(ReadOnlySpan<byte> bytes)
    {
        var r = new long[bytes.Length / 8];
        for (var i = 0; i < r.Length; i++) r[i] = BinaryPrimitives.ReadInt64LittleEndian(bytes[(i * 8)..]);
        return r;
    }

    public static double[] UnpackDouble(ReadOnlySpan<byte> bytes)
    {
        var r = new double[bytes.Length / 8];
        for (var i = 0; i < r.Length; i++) r[i] = BinaryPrimitives.ReadDoubleLittleEndian(bytes[(i * 8)..]);
        return r;
    }

    public static string[] UnpackStrings(ReadOnlySpan<byte> bytes)
    {
        var list = new List<string>();
        var start = 0;
        for (var i = 0; i < bytes.Length; i++)
        {
            if (bytes[i] != 0) continue;
            list.Add(Encoding.UTF8.GetString(bytes[start..i]));
            start = i + 1;
        }
        return list.ToArray();
    }

    public static ulong NowMs() => (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}
