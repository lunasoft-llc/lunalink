namespace LunaLink.Bridge.Mqtt;

/// <summary>How the bridge presents LunaLink values on the broker.</summary>
public enum LunaLinkMqttMode
{
    /// <summary>One topic per tag, JSON payload: <c>{TopicPrefix}/{nodeId}/{tagPath or tagName or tagId}</c>.</summary>
    Json = 0,
    /// <summary>Every LunaLink node appears as a Sparkplug B edge node (NBIRTH, NDATA, NDEATH, NCMD).</summary>
    SparkplugB = 1
}

/// <summary>Settings of <see cref="LunaLinkMqttBridge"/>.</summary>
public sealed class LunaLinkMqttBridgeOptions
{
    /// <summary>Broker host name or address.</summary>
    public string Host { get; set; } = "localhost";

    /// <summary>Broker TCP port (1883 plain, 8883 TLS by convention).</summary>
    public int Port { get; set; } = 1883;

    /// <summary>Connect to the broker over TLS.</summary>
    public bool UseTls { get; set; }

    /// <summary>Accept any broker certificate. Only for tests and closed networks.</summary>
    public bool AllowUntrustedCertificates { get; set; }

    /// <summary>Broker user name. Null or empty means anonymous.</summary>
    public string? Username { get; set; }

    /// <summary>Broker password.</summary>
    public string? Password { get; set; }

    /// <summary>
    /// Prefix of the MQTT client ids. JSON mode uses one connection (<c>{prefix}-json</c>), Sparkplug B mode one
    /// connection per LunaLink node (<c>{prefix}-{edgeNodeId}</c>), because every edge node needs its own last will.
    /// </summary>
    public string ClientIdPrefix { get; set; } = "lunalink-bridge";

    /// <summary>MQTT keep-alive in seconds.</summary>
    public int KeepAliveSeconds { get; set; } = 30;

    /// <summary>Delay between broker reconnect attempts in seconds.</summary>
    public int ReconnectDelaySeconds { get; set; } = 5;

    /// <summary>JSON or Sparkplug B.</summary>
    public LunaLinkMqttMode Mode { get; set; } = LunaLinkMqttMode.Json;

    /// <summary>JSON mode: first topic segment.</summary>
    public string TopicPrefix { get; set; } = "lunalink";

    /// <summary>JSON mode: QoS (0, 1 or 2) of value and status messages.</summary>
    public int QualityOfService { get; set; } = 1;

    /// <summary>JSON mode: publish value messages with the retain flag, so a new subscriber gets the last value.</summary>
    public bool Retain { get; set; }

    /// <summary>Sparkplug B: group id (second topic segment). Must not contain '+', '/' or '#'.</summary>
    public string GroupId { get; set; } = "LunaLink";

    /// <summary>
    /// Sparkplug B: maps a LunaLink NodeId to the edge node id. Null uses the NodeId with the characters
    /// '+', '/', '#' and white space replaced by '_'.
    /// </summary>
    public Func<string, string>? EdgeNodeIdFactory { get; set; }

    /// <summary>
    /// Sparkplug B: QoS of NBIRTH and NDATA. The Sparkplug specification says 0. NDEATH (the will and the explicit
    /// message) always uses QoS 1.
    /// </summary>
    public int SparkplugQualityOfService { get; set; }

    /// <summary>
    /// Sparkplug B: id of the primary host application. When set, the bridge subscribes to
    /// <c>spBv1.0/STATE/{id}</c>, publishes nothing until that host is online, and sends a new NBIRTH each time the host
    /// comes online. Null means the bridge does not wait for a host.
    /// </summary>
    public string? HostApplicationId { get; set; }

    /// <summary>Maximum number of metrics in one NDATA message. Larger batches are split.</summary>
    public int MaxMetricsPerMessage { get; set; } = 1000;

    /// <summary>
    /// Maximum number of queued value batches per node while the broker is slow or unreachable. Batches beyond the limit
    /// are dropped (the master is never slowed down by the bridge).
    /// </summary>
    public int QueueCapacity { get; set; } = 10_000;

    /// <summary>Number of times the bridge asks a node for its tag list (browse) before it gives up.</summary>
    public int BrowseAttempts { get; set; } = 4;

    /// <summary>Time in milliseconds one browse attempt may take before it is repeated.</summary>
    public int BrowseTimeoutMs { get; set; } = 3000;

    /// <summary>Delay between browse attempts in milliseconds.</summary>
    public int BrowseRetryDelayMs { get; set; } = 500;

    private static readonly char[] SparkplugIllegal = { '+', '/', '#' };
    private static readonly char[] WildcardChars = { '+', '#' };

    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(Host)) throw new ArgumentException("Host is required.", nameof(Host));
        if (Port is < 1 or > 65535) throw new ArgumentOutOfRangeException(nameof(Port));
        if (QualityOfService is < 0 or > 2) throw new ArgumentOutOfRangeException(nameof(QualityOfService));
        if (SparkplugQualityOfService is < 0 or > 2) throw new ArgumentOutOfRangeException(nameof(SparkplugQualityOfService));
        if (MaxMetricsPerMessage < 1) throw new ArgumentOutOfRangeException(nameof(MaxMetricsPerMessage));
        if (Mode == LunaLinkMqttMode.SparkplugB)
        {
            if (string.IsNullOrWhiteSpace(GroupId) || GroupId.IndexOfAny(SparkplugIllegal) >= 0)
                throw new ArgumentException("GroupId must not be empty or contain '+', '/' or '#'.", nameof(GroupId));
        }
        else if (string.IsNullOrWhiteSpace(TopicPrefix) || TopicPrefix.IndexOfAny(WildcardChars) >= 0)
            throw new ArgumentException("TopicPrefix must not be empty or contain '+' or '#'.", nameof(TopicPrefix));
    }

    internal string EdgeNodeId(string nodeId)
    {
        var id = EdgeNodeIdFactory?.Invoke(nodeId) ?? nodeId;
        var result = new string(id.Select(c => c is '+' or '/' or '#' || char.IsWhiteSpace(c) ? '_' : c).ToArray());
        return result.Length == 0 ? "_" : result;
    }
}
