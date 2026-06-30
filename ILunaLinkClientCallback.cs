using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace LunaLink;

public class LunaLinkTagSnapshot
{
    public Guid TagId { get; set; }
    public object? Value { get; set; }
    public LunaLinkQuality Quality { get; set; }
    public DateTimeOffset Timestamp { get; set; }
    public LunaLinkDataType DataType { get; set; }
}

public interface ILunaLinkClientCallback
{
    Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct);
    Task ProcessDataPointAsync(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType);
    Task<bool> WriteTagAsync(Guid tagId, object? value, CancellationToken ct);
    Task<int> GetConnectedDeviceCountAsync(CancellationToken ct);
}
