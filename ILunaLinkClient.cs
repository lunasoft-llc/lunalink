using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace LunaLink;

public interface ILunaLinkClient
{
    bool IsConnected { get; }
    Task SendTagDeltaAsync(IEnumerable<(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)> deltas, CancellationToken ct = default);
}
