namespace LunaLink;

public enum LunaLinkDataType : byte
{
    Bool = 0,
    Int16 = 1,
    UInt16 = 2,
    Int32 = 3,
    UInt32 = 4,
    Float32 = 5,
    Float64 = 6,
    String = 7,
    Enum = 8,
    Json = 9
}

public enum LunaLinkQuality : byte
{
    Good = 1,
    Bad = 2,
    Uncertain = 3,
    NotConnected = 4
}
