using System;
using System.Text.Json;
using System.Buffers.Binary;
using System.Text;
using MessagePack;

namespace LunaLink;

/// <summary>
/// Encodes/decodes tag values to/from compact byte arrays for LunaLink transport.
/// </summary>
public static class LunaLinkValueEncoder
{
    private static object? Unbox(object? value, LunaLinkDataType type)
    {
        if (value is JsonElement je)
        {
            return type switch
            {
                LunaLinkDataType.Bool => je.ValueKind == JsonValueKind.True || (je.ValueKind == JsonValueKind.Number && je.GetDouble() != 0),
                LunaLinkDataType.Int16 => je.GetInt16(),
                LunaLinkDataType.UInt16 => je.GetUInt16(),
                LunaLinkDataType.Int32 => je.GetInt32(),
                LunaLinkDataType.UInt32 => je.GetUInt32(),
                LunaLinkDataType.Float32 => je.GetSingle(),
                LunaLinkDataType.Float64 => je.GetDouble(),
                _ => je.ToString()
            };
        }
        return value;
    }

    public static byte[] Encode(object? value, LunaLinkDataType dataType)
    {
        if (value is null) return [];

        value = Unbox(value, dataType);

        return dataType switch
        {
            LunaLinkDataType.Bool => [(Convert.ToBoolean(value) ? (byte)1 : (byte)0)],
            LunaLinkDataType.Int16 => EncodeInt16(Convert.ToInt16(value)),
            LunaLinkDataType.UInt16 => EncodeUInt16(Convert.ToUInt16(value)),
            LunaLinkDataType.Int32 => EncodeInt32(Convert.ToInt32(value)),
            LunaLinkDataType.UInt32 => EncodeUInt32(Convert.ToUInt32(value)),
            LunaLinkDataType.Float32 => EncodeFloat(Convert.ToSingle(value)),
            LunaLinkDataType.Float64 => EncodeDouble(Convert.ToDouble(value)),
            LunaLinkDataType.String or LunaLinkDataType.Enum or LunaLinkDataType.Json
                => Encoding.UTF8.GetBytes(value!.ToString() ?? ""),
            LunaLinkDataType.Int64Array => MessagePackSerializer.Serialize(ToArray<long>(value!, Convert.ToInt64)),
            LunaLinkDataType.Float64Array => MessagePackSerializer.Serialize(ToArray<double>(value!, Convert.ToDouble)),
            LunaLinkDataType.StringArray => MessagePackSerializer.Serialize(ToArray<string>(value!, v => v?.ToString() ?? "")),
            LunaLinkDataType.Blob => value is byte[] b ? b : value is ReadOnlyMemory<byte> m ? m.ToArray() : Convert.FromBase64String(value!.ToString() ?? ""),
            _ => Encoding.UTF8.GetBytes(value!.ToString() ?? "")
        };
    }

    /// <summary>True for the array and blob types that need <c>arrays-v1</c>.</summary>
    public static bool IsArrayType(LunaLinkDataType type) => type is >= LunaLinkDataType.Int64Array and <= LunaLinkDataType.Blob;

    private static T[] ToArray<T>(object value, Func<object, T> convert)
    {
        if (value is T[] typed) return typed;
        if (value is JsonElement { ValueKind: JsonValueKind.Array } je)
            return je.EnumerateArray().Select(e => convert(e.ValueKind switch
            {
                JsonValueKind.Number when typeof(T) == typeof(long) => e.GetInt64(),
                JsonValueKind.Number => e.GetDouble(),
                _ => (object)e.ToString()
            })).ToArray();
        if (value is System.Collections.IEnumerable seq and not string)
            return seq.Cast<object>().Select(convert).ToArray();
        throw new ArgumentException($"Value of type {value.GetType().Name} is not an array.");
    }

    public static object? Decode(byte[] bytes, LunaLinkDataType dataType)
    {
        if (bytes.Length == 0) return null;

        return dataType switch
        {
            LunaLinkDataType.Bool => bytes[0] != 0,
            LunaLinkDataType.Int16 => BinaryPrimitives.ReadInt16BigEndian(bytes),
            LunaLinkDataType.UInt16 => BinaryPrimitives.ReadUInt16BigEndian(bytes),
            LunaLinkDataType.Int32 => BinaryPrimitives.ReadInt32BigEndian(bytes),
            LunaLinkDataType.UInt32 => BinaryPrimitives.ReadUInt32BigEndian(bytes),
            LunaLinkDataType.Float32 => ReadFloat(bytes),
            LunaLinkDataType.Float64 => ReadDouble(bytes),
            LunaLinkDataType.String or LunaLinkDataType.Enum or LunaLinkDataType.Json
                => Encoding.UTF8.GetString(bytes),
            LunaLinkDataType.Int64Array => MessagePackSerializer.Deserialize<long[]>(bytes),
            LunaLinkDataType.Float64Array => MessagePackSerializer.Deserialize<double[]>(bytes),
            LunaLinkDataType.StringArray => MessagePackSerializer.Deserialize<string[]>(bytes),
            LunaLinkDataType.Blob => bytes,
            _ => Encoding.UTF8.GetString(bytes)
        };
    }

    private static byte[] EncodeInt16(short v) { var b = new byte[2]; BinaryPrimitives.WriteInt16BigEndian(b, v); return b; }
    private static byte[] EncodeUInt16(ushort v) { var b = new byte[2]; BinaryPrimitives.WriteUInt16BigEndian(b, v); return b; }
    private static byte[] EncodeInt32(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32BigEndian(b, v); return b; }
    private static byte[] EncodeUInt32(uint v) { var b = new byte[4]; BinaryPrimitives.WriteUInt32BigEndian(b, v); return b; }

    private static byte[] EncodeFloat(float v)
    {
        var b = new byte[4];
        BinaryPrimitives.WriteSingleBigEndian(b, v);
        return b;
    }

    private static byte[] EncodeDouble(double v)
    {
        var b = new byte[8];
        BinaryPrimitives.WriteDoubleBigEndian(b, v);
        return b;
    }

    private static float ReadFloat(byte[] bytes) => BinaryPrimitives.ReadSingleBigEndian(bytes);
    private static double ReadDouble(byte[] bytes) => BinaryPrimitives.ReadDoubleBigEndian(bytes);
}
