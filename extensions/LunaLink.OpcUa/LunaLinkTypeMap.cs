using Opc.Ua;

namespace LunaLink.OpcUa;

/// <summary>Mapping between LunaLink and OPC UA types, qualities and write results.</summary>
internal static class LunaLinkTypeMap
{
    public static NodeId DataTypeId(LunaLinkDataType t) => t switch
    {
        LunaLinkDataType.Bool => DataTypeIds.Boolean,
        LunaLinkDataType.Int16 => DataTypeIds.Int16,
        LunaLinkDataType.UInt16 => DataTypeIds.UInt16,
        LunaLinkDataType.Int32 => DataTypeIds.Int32,
        LunaLinkDataType.UInt32 => DataTypeIds.UInt32,
        LunaLinkDataType.Float32 => DataTypeIds.Float,
        LunaLinkDataType.Float64 => DataTypeIds.Double,
        LunaLinkDataType.String or LunaLinkDataType.Enum or LunaLinkDataType.Json => DataTypeIds.String,
        LunaLinkDataType.Int64Array => DataTypeIds.Int64,
        LunaLinkDataType.Float64Array => DataTypeIds.Double,
        LunaLinkDataType.StringArray => DataTypeIds.String,
        LunaLinkDataType.Blob => DataTypeIds.ByteString,
        _ => DataTypeIds.BaseDataType
    };

    public static int ValueRank(LunaLinkDataType t) =>
        t is LunaLinkDataType.Int64Array or LunaLinkDataType.Float64Array or LunaLinkDataType.StringArray
            ? ValueRanks.OneDimension
            : ValueRanks.Scalar;

    public static bool IsNumeric(LunaLinkDataType t) => t is
        LunaLinkDataType.Int16 or LunaLinkDataType.UInt16 or LunaLinkDataType.Int32 or LunaLinkDataType.UInt32 or
        LunaLinkDataType.Float32 or LunaLinkDataType.Float64;

    public static StatusCode Status(LunaLinkQuality q) => q switch
    {
        LunaLinkQuality.Good => StatusCodes.Good,
        LunaLinkQuality.Uncertain => StatusCodes.Uncertain,
        LunaLinkQuality.NotConnected => StatusCodes.BadNotConnected,
        _ => StatusCodes.Bad
    };

    /// <summary>Converts a LunaLink value to the CLR type the OPC UA variable of that data type holds.</summary>
    public static object? ToOpc(object? v, LunaLinkDataType t)
    {
        if (v is null) return null;
        return t switch
        {
            LunaLinkDataType.Bool => Convert.ToBoolean(v),
            LunaLinkDataType.Int16 => Convert.ToInt16(v),
            LunaLinkDataType.UInt16 => Convert.ToUInt16(v),
            LunaLinkDataType.Int32 => Convert.ToInt32(v),
            LunaLinkDataType.UInt32 => Convert.ToUInt32(v),
            LunaLinkDataType.Float32 => Convert.ToSingle(v),
            LunaLinkDataType.Float64 => Convert.ToDouble(v),
            LunaLinkDataType.String or LunaLinkDataType.Enum or LunaLinkDataType.Json => v.ToString() ?? "",
            LunaLinkDataType.Int64Array => ToArray(v, Convert.ToInt64),
            LunaLinkDataType.Float64Array => ToArray(v, Convert.ToDouble),
            LunaLinkDataType.StringArray => ToArray(v, x => x?.ToString() ?? ""),
            LunaLinkDataType.Blob => v is byte[] b ? b : v is ReadOnlyMemory<byte> m ? m.ToArray() : throw new InvalidCastException("Blob value is not a byte array."),
            _ => v
        };
    }

    private static T[] ToArray<T>(object v, Func<object, T> convert)
    {
        if (v is T[] typed) return typed;
        if (v is System.Collections.IEnumerable seq and not string) return seq.Cast<object>().Select(convert).ToArray();
        throw new InvalidCastException($"Value of type {v.GetType().Name} is not an array.");
    }

    public static bool TryParseDataType(string? text, out LunaLinkDataType type) =>
        Enum.TryParse(text, ignoreCase: true, out type) && Enum.IsDefined(type);

    public static ServiceResult WriteResult(TagWriteAckMessage ack)
    {
        switch (ack.Status)
        {
            case LunaLinkWriteStatus.Succeeded:
                return ServiceResult.Good;
            case LunaLinkWriteStatus.Expired:
                return new ServiceResult(StatusCodes.BadTimeout, new LocalizedText("The write command expired before the node executed it."));
            case LunaLinkWriteStatus.Failed:
                return string.Equals(ack.ErrorMessage, "tag-not-writable", StringComparison.Ordinal)
                    ? new ServiceResult(StatusCodes.BadNotWritable, new LocalizedText("The tag is not writable."))
                    : new ServiceResult(StatusCodes.BadInternalError, new LocalizedText("The node rejected the write." + (string.IsNullOrEmpty(ack.ErrorMessage) ? "" : " " + ack.ErrorMessage)));
            default:
                return new ServiceResult(StatusCodes.BadTimeout, new LocalizedText("The node did not confirm the write (outcome unknown)."));
        }
    }
}
