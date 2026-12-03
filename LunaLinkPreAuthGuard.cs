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

    private sealed class Pending(string ip, object key, Func<Task> evict)
    {
        public string Ip { get; } = ip;
        public object Key { get; set; } = key;
        public Func<Task> Evict { get; set; } = evict;
    }

    private sealed class FailureState
    {
        public readonly Queue<DateTimeOffset> Recent = new();
        public DateTimeOffset LockedUntil;
        public TimeSpan NextLockout = TimeSpan.FromSeconds(2);
    }

    /// <summary>Total unauthenticated connections tracked.</summary>
    public int PendingCount { get { lock (_gate) return _pending.Count; } }

    /// <summary>
    /// The key limits apply to: the IPv4 address, or the /64 prefix of an IPv6 address (one subscriber
    /// usually holds a whole /64, so per-address limits would be trivial to bypass).
    /// </summary>
    public static string IpOf(string remoteEndpoint)
    {
        if (!IPEndPoint.TryParse(remoteEndpoint, out var ep)) return remoteEndpoint;
        var address = ep.Address.IsIPv4MappedToIPv6 ? ep.Address.MapToIPv4() : ep.Address;
        if (address.AddressFamily != System.Net.Sockets.AddressFamily.InterNetworkV6) return address.ToString();
        var bytes = address.GetAddressBytes();
        return Convert.ToHexString(bytes, 0, 8) + "::/64";
    }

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
    public List<LunaLinkConnection> Admit(string ip, LunaLinkConnection connection) =>
        Admit(ip, connection, () => connection.SendErrorAndCloseAsync(LunaLinkErrorCode.RateLimited, "Too many unauthenticated connections."))
            .Select(e => e.Key).OfType<LunaLinkConnection>().ToList();

    /// <summary>
    /// Tracks an unauthenticated peer under any key (an accepted socket before its TLS handshake, later its
    /// connection) and returns the entries to evict. The caller runs their <c>Evict</c> actions.
    /// </summary>
    public List<(object Key, Func<Task> Evict)> Admit(string ip, object key, Func<Task> evictAction)
    {
        var evict = new List<(object, Func<Task>)>();
        lock (_gate)
        {
            var connection = key;
            _pending.AddLast(new Pending(ip, key, evictAction));
            var perIp = Math.Max(1, _options.MaxUnauthenticatedConnectionsPerIp);
            var total = Math.Max(1, _options.MaxUnauthenticatedConnections);

            var count = 0;
            for (var n = _pending.First; n != null; n = n.Next) if (n.Value.Ip == ip) count++;
            for (var n = _pending.First; n != null && count > perIp;)
            {
                var next = n.Next;
                if (n.Value.Ip == ip && !ReferenceEquals(n.Value.Key, connection))
                {
                    evict.Add((n.Value.Key, n.Value.Evict));
                    _pending.Remove(n);
                    count--;
                }
                n = next;
            }
            while (_pending.Count > total && _pending.First != null &&
                   !ReferenceEquals(_pending.First.Value.Key, connection))
            {
                evict.Add((_pending.First.Value.Key, _pending.First.Value.Evict));
                _pending.RemoveFirst();
            }
        }
        return evict;
    }

    /// <summary>Moves a tracked entry to a new key and eviction action (socket to connection). False if it was evicted.</summary>
    public bool Rekey(object oldKey, object newKey, Func<Task> evictAction)
    {
        lock (_gate)
        {
            for (var n = _pending.First; n != null; n = n.Next)
            {
                if (!ReferenceEquals(n.Value.Key, oldKey)) continue;
                n.Value.Key = newKey;
                n.Value.Evict = evictAction;
                return true;
            }
            return false;
        }
    }

    /// <summary>Stops tracking a connection (authenticated or closed).</summary>
    public void Release(object connection)
    {
        lock (_gate)
        {
            for (var n = _pending.First; n != null; n = n.Next)
            {
                if (ReferenceEquals(n.Value.Key, connection))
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
            if (_failures.Count >= 10_000) PruneFailures(now);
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

    // Forget addresses that are not locked out and have no failure inside the window.
    private void PruneFailures(DateTimeOffset now)
    {
        var window = TimeSpan.FromSeconds(Math.Max(1, _options.FailedHelloWindowSeconds));
        foreach (var (ip, state) in _failures.ToList())
            if (state.LockedUntil <= now && (state.Recent.Count == 0 || now - state.Recent.Last() > window))
                _failures.Remove(ip);
    }

    /// <summary>A successful Hello resets the failure history of the IP.</summary>
    public void RecordSuccess(string ip)
    {
        lock (_gate) _failures.Remove(ip);
    }
}
