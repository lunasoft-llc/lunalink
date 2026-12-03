using System.Net;

namespace LunaLink;

/// <summary>
/// Limits what unauthenticated peers can hold on the master (spec section 6.7): connections per IP and in
/// total (the oldest is evicted, so a valid node always gets in) and a lockout after repeated failed Hellos.
/// </summary>
internal sealed class LunaLinkPreAuthGuard
{
    private readonly LunaLinkOptions _options;
    private readonly object _gate = new();
    private readonly LinkedList<Pending> _pending = new();
    private readonly Dictionary<string, FailureState> _failures = new(StringComparer.Ordinal);
    private readonly Func<DateTimeOffset> _clock;

    public LunaLinkPreAuthGuard(LunaLinkOptions options, Func<DateTimeOffset>? clock = null)
    {
        _options = options;
        _clock = clock ?? (() => DateTimeOffset.UtcNow);
    }

    private sealed record Pending(string Ip, LunaLinkConnection Connection);

    private sealed class FailureState
    {
        public readonly Queue<DateTimeOffset> Recent = new();
        public DateTimeOffset LockedUntil;
        public TimeSpan NextLockout = TimeSpan.FromSeconds(2);
    }

    /// <summary>Total unauthenticated connections tracked.</summary>
    public int PendingCount { get { lock (_gate) return _pending.Count; } }

    public static string IpOf(string remoteEndpoint) =>
        IPEndPoint.TryParse(remoteEndpoint, out var ep) ? ep.Address.ToString() : remoteEndpoint;

    /// <summary>True if the IP is locked out after failed Hellos.</summary>
    public bool IsLockedOut(string ip, out TimeSpan remaining)
    {
        lock (_gate)
        {
            remaining = TimeSpan.Zero;
            if (!_failures.TryGetValue(ip, out var state)) return false;
            remaining = state.LockedUntil - _clock();
            return remaining > TimeSpan.Zero;
        }
    }

    /// <summary>Tracks a new unauthenticated connection and returns the connections to evict.</summary>
    public List<LunaLinkConnection> Admit(string ip, LunaLinkConnection connection)
    {
        var evict = new List<LunaLinkConnection>();
        lock (_gate)
        {
            _pending.AddLast(new Pending(ip, connection));
            var perIp = Math.Max(1, _options.MaxUnauthenticatedConnectionsPerIp);
            var total = Math.Max(1, _options.MaxUnauthenticatedConnections);

            var count = 0;
            for (var n = _pending.First; n != null; n = n.Next) if (n.Value.Ip == ip) count++;
            for (var n = _pending.First; n != null && count > perIp;)
            {
                var next = n.Next;
                if (n.Value.Ip == ip && !ReferenceEquals(n.Value.Connection, connection))
                {
                    evict.Add(n.Value.Connection);
                    _pending.Remove(n);
                    count--;
                }
                n = next;
            }
            while (_pending.Count > total && _pending.First != null &&
                   !ReferenceEquals(_pending.First.Value.Connection, connection))
            {
                evict.Add(_pending.First.Value.Connection);
                _pending.RemoveFirst();
            }
        }
        return evict;
    }

    /// <summary>Stops tracking a connection (authenticated or closed).</summary>
    public void Release(LunaLinkConnection connection)
    {
        lock (_gate)
        {
            for (var n = _pending.First; n != null; n = n.Next)
            {
                if (ReferenceEquals(n.Value.Connection, connection))
                {
                    _pending.Remove(n);
                    return;
                }
            }
        }
    }

    /// <summary>Counts a failed Hello; returns the lockout that now applies, if any.</summary>
    public TimeSpan? RecordFailure(string ip)
    {
        lock (_gate)
        {
            var now = _clock();
            if (!_failures.TryGetValue(ip, out var state)) _failures[ip] = state = new FailureState();
            var window = TimeSpan.FromSeconds(Math.Max(1, _options.FailedHelloWindowSeconds));
            while (state.Recent.Count > 0 && now - state.Recent.Peek() > window) state.Recent.Dequeue();
            state.Recent.Enqueue(now);
            if (state.Recent.Count < Math.Max(1, _options.FailedHelloLimit)) return null;

            var lockout = state.NextLockout;
            state.LockedUntil = now + lockout;
            var doubled = TimeSpan.FromTicks(Math.Min(lockout.Ticks * 2, TimeSpan.FromSeconds(300).Ticks));
            state.NextLockout = doubled;
            return lockout;
        }
    }

    /// <summary>A successful Hello resets the failure history of the IP.</summary>
    public void RecordSuccess(string ip)
    {
        lock (_gate) _failures.Remove(ip);
    }
}
