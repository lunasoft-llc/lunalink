![LunaLink: a Ping frame shown byte for byte. The magic bytes 4c 4c 4e 4b spell LLNK, followed by version, type, flags, sequence, length, a MessagePack payload and a CRC-16.](https://raw.githubusercontent.com/lunasoft-llc/lunalink-examples/main/docs/assets/lunalink-banner-light.png)

# LunaLink

[![NuGet](https://img.shields.io/nuget/v/LunaLink?style=flat-square&logo=nuget&label=nuget)](https://www.nuget.org/packages/LunaLink/)
[![Downloads](https://img.shields.io/nuget/dt/LunaLink?style=flat-square&label=downloads)](https://www.nuget.org/packages/LunaLink/)
[![LunaLink.Bridge.Mqtt](https://img.shields.io/nuget/vpre/LunaLink.Bridge.Mqtt?style=flat-square&logo=nuget&label=Bridge.Mqtt)](https://www.nuget.org/packages/LunaLink.Bridge.Mqtt/)
[![LunaLink.OpcUa](https://img.shields.io/nuget/vpre/LunaLink.OpcUa?style=flat-square&logo=nuget&label=OpcUa)](https://www.nuget.org/packages/LunaLink.OpcUa/)
[![.NET 10](https://img.shields.io/badge/.NET-10-15171a?style=flat-square)](https://dotnet.microsoft.com/)
[![Examples](https://img.shields.io/badge/examples-GitHub-0d7a64?style=flat-square&logo=github)](https://github.com/lunasoft-llc/lunalink-examples)

LunaLink moves real-time tag values from edge nodes (PLC gateways, field controllers, edge PCs) to a central master, and carries write commands back. It is a compact binary protocol and a .NET library built for SCADA and industrial IoT networks that drop, stall and reconnect.

A node writes every batch to a local SQLite outbox and deletes it only after the master confirms it was processed. A durable sequence number lets the master reject duplicates and detect gaps, and a full-state resync recovers when history is no longer available. The protocol handles this, so your application code only publishes values and receives them.

LunaLink runs inside [Lunasoft SCADA](https://lunasoft.az/en/products/luna-scada) and can be embedded in any .NET 10 application.

```shell
dotnet add package LunaLink
```

## At a glance

| | |
|---|---|
| **Delivery** | Durable outbox, windowed ordered replay, application-level acknowledgements, duplicate filtering, gap detection, full-state resync, optional exactly-once inbox |
| **Wire** | 17-byte frame overhead, MessagePack payloads, portable LZ4 block compression, CRC-16 (optional on TLS) |
| **Security** | Shared, per-node or certificate-bound credentials, per-node tag authorization, TLS 1.3 and mutual TLS, pre-authentication limits and lockout |
| **Data model** | Typed scalar, array and blob values, source timestamps, quality codes, tag metadata and browse, events and alarms with acknowledgement, history backfill |
| **Control** | Remote writes with idempotent command IDs, expiry, result queries and a writable-tag allow list |
| **Operations** | Dead-node detection, `Goodbye` on planned stops, clock-skew detection, metrics, tracing, health checks, master failover |
| **Hosting** | Master and node run as `BackgroundService` with dependency injection, options and structured logging |
| **Constrained nodes** | Per-node negotiation of compression and maximum payload size; a C node for ESP32 and STM32 |
| **Open** | Public [specification](https://github.com/lunasoft-llc/lunalink/blob/main/docs/PROTOCOL.md), [conformance tool](#conformance), Wireshark dissector, Python and Go nodes |

## What's new in 2.0

LunaLink 2.0 implements protocol revision 2.0. The frame format is unchanged and every new feature is negotiated, so 1.x nodes and masters keep working with 2.0 peers. The full list is in the [changelog](https://github.com/lunasoft-llc/lunalink/blob/main/docs/CHANGELOG.md).

- **Node identity.** Per-node tokens (`AuthMode = PerNode`) or client certificates bound to the NodeId (`AuthMode = Certificate`). One node's credentials can no longer impersonate another node.
- **Authorization.** Each node may publish only its own tags, and the master writes only tags marked writable.
- **Liveness.** A node that stops sending heartbeats is marked offline within a few intervals; planned stops send `Goodbye`; the master reports why every session ended.
- **Faster catch-up.** Windowed delivery sends up to 16 batches per round trip by default, which replays a backlog over a 600 ms link more than ten times faster.
- **Tag metadata and browse.** Units, ranges, descriptions and paths travel with the inventory, and `LunaLinkNodeTracker.BrowseAsync` lists a node's tags without prior configuration.
- **Events and alarms.** Events travel through the durable outbox and reach the master exactly once; operators acknowledge them back to the node.
- **Arrays and blobs.** `Int64Array`, `Float64Array`, `StringArray` and `Blob` data types.
- **Batch callback and exactly-once processing.** `ProcessBatchAsync(nodeId, nodeSequence, points, ct)` replaces the per-value callback, and a transactional inbox store can commit values and sequence in one database transaction.
- **Master failover.** Nodes take a list of masters; masters share an inbox and hold a lease per node.
- **Observability.** A `LunaLink` meter and activity source, and health checks for master and node.
- **Bridges (preview).** [`LunaLink.Bridge.Mqtt`](https://github.com/lunasoft-llc/lunalink/tree/main/extensions/LunaLink.Bridge.Mqtt) mirrors master data to MQTT as JSON or Sparkplug B, and [`LunaLink.OpcUa`](https://github.com/lunasoft-llc/lunalink/tree/main/extensions/LunaLink.OpcUa) exposes nodes and tags as an OPC UA server. Both ship as `2.0.0-preview.1`.
- **Breaking:** `IsChaosMode` is removed, `LunaLinkInbox` is replaced by `LunaLinkSqliteInboxStore`, and `ProcessDataPointAsync` on the master callback is obsolete (it still works through the default `ProcessBatchAsync`).

## What's new in 1.2

- **Free and open source.** LunaLink is now MIT licensed. The 50-tag limit, license keys, online validation and obfuscation are gone, and the offline outbox works for everyone. `LunaLinkOptions.LicenseKey` is ignored and marked obsolete.

## What's new in 1.1

- **Capability negotiation.** A node can ask the master never to compress frames and to keep every payload under a size it chooses. Snapshots and broadcasts are split to fit. This opens LunaLink to microcontroller nodes.
- **Hardened master.** Requests are served only after a successful Hello, rejected and silent connections are closed, and stale connections no longer remove a reconnected node.
- **Outbox fix.** An outbox that once reached its size limit accepts new batches again after it drains.
- **Package fix (1.1.1).** The package now declares its `Microsoft.Extensions` dependencies, so it also builds in projects without the generic host.
- **Client fix (1.1.3).** Stopping a `LunaLinkClient` now closes its connection, so the master sees the node go offline immediately instead of when the process exits.
- **Storage fix (1.1.4).** LunaLink no longer stores its databases in the working directory on Linux hosts without `~/.local/share`; see [Data directory](#data-directory).

## Official examples

The [LunaLink Examples repository](https://github.com/lunasoft-llc/lunalink-examples) contains complete Windows Forms Master and Node applications with lifecycle controls, live telemetry, structured logs, configuration, TLS guidance, and troubleshooting.

```shell
git clone https://github.com/lunasoft-llc/lunalink-examples.git
```

## Quick start

### 1. Run a master

Implement the callback that connects LunaLink to your historian, HMI, or application services:

```csharp
using LunaLink;

public sealed class MasterCallback : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(
        string nodeId,
        string nodeName,
        string remoteEndpoint,
        CancellationToken ct)
    {
        Console.WriteLine($"Connected: {nodeName} ({nodeId}) from {remoteEndpoint}");
        return Task.CompletedTask;
    }

    public Task ProcessBatchAsync(
        string nodeId,
        long nodeSequence,
        IReadOnlyList<LunaLinkDataPoint> points,
        CancellationToken ct)
    {
        foreach (var p in points)
            Console.WriteLine($"{nodeId} #{nodeSequence}: {p.TagName ?? p.TagId.ToString()} = {p.Value} [{p.Quality}]");
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(
        IEnumerable<Guid>? tagIds,
        CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());
}
```

`ProcessBatchAsync` receives every value of one batch together with the node and its sequence number, so you can store a batch in one transaction. Optional callbacks (`OnNodeDisconnectedAsync`, `ProcessEventsAsync`, `OnUnauthorizedTagAsync`, `OnClockSkewAsync`) have empty defaults.

Register the master in your host:

```csharp
builder.Services.Configure<LunaLinkOptions>(
    builder.Configuration.GetSection(LunaLinkOptions.Section));
builder.Services.AddSingleton<LunaLinkNodeTracker>();
builder.Services.AddSingleton<ILunaLinkServerCallback, MasterCallback>();
builder.Services.AddHostedService<LunaLinkServer>();
```

```json
{
  "LunaLink": {
    "Port": 7788,
    "AuthToken": "replace-with-a-secret"
  }
}
```

### 2. Connect an edge node

Implement the node callback. The first four methods are required; inventory and history methods have safe empty defaults and can be added when needed.

```csharp
using LunaLink;

public sealed class NodeCallback : ILunaLinkClientCallback
{
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(
        IEnumerable<Guid>? tagIds,
        CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task ProcessDataPointAsync(
        Guid tagId,
        string? tagName,
        object? value,
        LunaLinkQuality quality,
        DateTimeOffset timestamp,
        LunaLinkDataType dataType) => Task.CompletedTask;

    public Task<bool> WriteTagAsync(
        Guid tagId,
        string? tagName,
        object? value,
        CancellationToken ct) => Task.FromResult(false);

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct) =>
        Task.FromResult(0);
}
```

Register one shared client instance as both the hosted service and the application-facing `ILunaLinkClient`:

```csharp
builder.Services.Configure<LunaLinkOptions>(
    builder.Configuration.GetSection(LunaLinkOptions.Section));
builder.Services.AddSingleton<ILunaLinkClientCallback, NodeCallback>();
builder.Services.AddSingleton<LunaLinkOutbox>();
builder.Services.AddSingleton<LunaLinkClient>();
builder.Services.AddSingleton<ILunaLinkClient>(sp =>
    sp.GetRequiredService<LunaLinkClient>());
builder.Services.AddHostedService(sp =>
    sp.GetRequiredService<LunaLinkClient>());
```

```json
{
  "LunaLink": {
    "MasterHost": "10.0.0.10",
    "Port": 7788,
    "NodeId": "line-1-edge",
    "NodeName": "Production Line 1",
    "AuthToken": "replace-with-a-secret"
  }
}
```

Send one or more tag changes from application code:

```csharp
public sealed class TelemetryPublisher(ILunaLinkClient client)
{
    public Task PublishTemperatureAsync(Guid tagId, double value, CancellationToken ct) =>
        client.SendTagDeltaAsync(
        [
            (
                tagId,
                "reactor.temperature",
                value,
                LunaLinkQuality.Good,
                DateTimeOffset.UtcNow,
                LunaLinkDataType.Float64
            )
        ],
        ct);
}
```

The client reconnects and replays pending data automatically.

## How it works

```text
 Edge node                         Master
    |                                 |
    |------ Hello + authentication -->|
    |<--------- Accepted -------------|
    |------ Ordered tag delta -------->|
    |<------- Application ACK --------|
    |------ Heartbeat + inventory ---->|
    |<--------- Heartbeat ACK --------|
    |<------- Remote tag write -------|
    |--------- Write result ---------->|
```

Every frame has a fixed header, protocol version, message type, flags, sequence number, payload length, and CRC-16 integrity value. Payloads are MessagePack encoded and larger payloads are compressed with LZ4.

When a node is offline, tag batches are stored in SQLite. Confirmed batches are removed only after the master returns an application-level acknowledgement. Large backlogs can be replaced safely by a current full-state baseline while normal-sized backlogs retain ordered replay.

## Configuration

| Setting | Default | Applies to | Description |
|---|---:|---|---|
| `Port` | `7788` | Both | TCP port |
| `UseTls` | `false` | Both | Enables TLS transport |
| `AuthToken` | `null` | Both | Shared authentication token |
| `HandshakeTimeoutSeconds` | `10` | Master | Time a new connection has to finish TLS and send a valid Hello before it is closed |
| `MasterHost` | `null` | Node | Master hostname or IP address |
| `NodeId` | persisted generated ID | Node | Explicit identity, or an automatically generated identity retained across restarts |
| `CommandStatePath` | `null` | Node | SQLite file for node identity and write results. Defaults to `commands.db` in the [data directory](#data-directory) |
| `NodeName` | machine name | Node | Human-readable node name |
| `ReconnectDelaySeconds` | `5` | Node | Initial reconnect delay |
| `MaxRetryDelaySeconds` | `60` | Node | Maximum reconnect delay |
| `AckTimeoutSeconds` | `5` | Node | Delivery acknowledgement timeout |
| `AcceptCompressedFrames` | `true` | Node | `false` asks the master never to send compressed frames |
| `MaxReceivePayloadBytes` | `4 MiB` | Node | Largest payload the node accepts (minimum 512). The master splits snapshots and broadcasts to fit |
| `OutboxReplayCollapseThreshold` | `1024` | Node | Pending-batch threshold for full-state resync |
| `OutboxMaxBytes` | `512 MiB` | Node | Persistent outbox size limit |
| `OutboxRetentionDays` | `7` | Node | Persistent outbox retention |
| `HistorySyncMode` | `Parallel` | Node | `Discard`, `Full`, or `Parallel` |
| `HistoryBatchSize` | `2000` | Node | Samples per history batch |
| `HistoryBatchDelayMilliseconds` | `100` | Node | Delay between history batches |
| `AuthMode` | `Shared` | Master | `Shared`, `PerNode` or `Certificate` (see [Node identity](#node-identity-and-authorization)) |
| `NodeRegistryPath` | `null` | Master | JSON node registry for `PerNode` and `Certificate` modes |
| `ClientCertificateAuthorityPath` | `null` | Master | CA that issues node certificates in `Certificate` mode |
| `UnauthorizedTagMode` | `Log` | Master | `Off`, `Log` or `Reject` for values of tags a node does not own |
| `HeartbeatIntervalSeconds` | `5` | Master | Heartbeat interval announced to nodes |
| `HeartbeatMissLimit` | `3` | Master | Missed intervals before a node is marked offline |
| `ClockSkewThresholdSeconds` | `5` | Master | Clock difference that raises `OnClockSkewAsync` |
| `MarkClockSkewedValuesUncertain` | `false` | Master | Downgrade `Good` values from a skewed node to `Uncertain` |
| `MaxUnauthenticatedConnectionsPerIp` | `32` | Master | Pre-authentication limit per remote IP |
| `MaxUnauthenticatedConnections` | `512` | Master | Pre-authentication limit in total |
| `FailedHelloLimit` / `FailedHelloWindowSeconds` | `5` / `60` | Master | Failed Hello attempts before an exponential lockout |
| `MaxDeliveryWindow` | `64` | Master | Largest delivery window granted |
| `InboxPath` | `null` | Master | SQLite inbox file. Defaults to `master-inbox.db` in the data directory |
| `EnableFailoverLeases` / `MasterId` / `LeaseSeconds` | `false` / generated per process / `15` | Master | Failover pair sharing one inbox |
| `MasterEndpoints` | `[]` | Node | Masters to try in order, as `host:port` |
| `DeliveryWindow` | `16` | Node | Batches in flight before waiting for acknowledgements |
| `UseLz4Block` | `true` | Node | Offer the portable compression container |
| `PinnedServerCertificateSha256` | `null` | Node | Accept only this master certificate (hex SHA-256) |
| `MaxArrayValueBytes` | `1 MiB` | Both | Largest encoded array or blob value |
| `AllowNoCrc` | `true` | Both | Skip the CRC on TLS connections when both sides agree |

All settings are properties of `LunaLinkOptions` and bind from the `LunaLink` configuration section.

### Data directory

The outbox (`outbox.db`), the master inbox (`master-inbox.db`), and node write results (`commands.db`) live in one directory:

1. `SCADA_DATA_DIR`, when the environment variable is set and not blank.
2. Otherwise `LunaLink` under local application data (`%LOCALAPPDATA%` on Windows, `~/.local/share` on Linux). The folder is created when it does not exist yet.

Versions up to 1.1.3 used `LunaLink` under the working directory on Linux hosts without `~/.local/share`. If that folder exists and the new location is still empty, it is kept, so an upgrade does not lose unsent batches. In containers, set `SCADA_DATA_DIR` to a volume that belongs to the deployment: a master inbox that outlives its nodes' state treats their new batches as duplicates.

## TLS and mutual TLS

Master configuration:

```json
{
  "LunaLink": {
    "Port": 7788,
    "UseTls": true,
    "CertificatePath": "certs/master.pfx",
    "CertificatePassword": "use-a-secret-provider",
    "ClientCertificateRequired": true
  }
}
```

Node configuration:

```json
{
  "LunaLink": {
    "MasterHost": "scada.example.com",
    "Port": 7788,
    "UseTls": true,
    "ValidateServerCertificate": true,
    "ClientCertificatePath": "certs/node.pfx",
    "ClientCertificatePassword": "use-a-secret-provider"
  }
}
```

Keep credentials outside committed configuration in production. Do not disable server-certificate validation outside controlled development environments.

## Node identity and authorization

With `AuthMode = PerNode` the master checks each node's token against a registry entry for its NodeId. Only SHA-256 digests are stored, and two digests per node allow rotation without downtime. With `AuthMode = Certificate` the master requires a client certificate issued by `ClientCertificateAuthorityPath` whose CN, or SAN URI `urn:lunalink:node:<id>`, names the node.

```json
{
  "nodes": [
    {
      "nodeId": "line-1-edge",
      "tokenHashes": [ "<hex sha-256 of the token>" ],
      "ownedTags": [ "Line1/" ],
      "writableTags": [ "Line1/Setpoints/" ],
      "readableTags": [ "node:line-2-edge" ]
    }
  ]
}
```

`LunaLinkNodeRegistry.HashToken(token)` computes a digest. The file is reloaded when it changes. Applications that keep nodes in their own database implement `ILunaLinkNodeRegistry` instead. Owned and writable tags are GUIDs or name prefixes ending in `/` or `*`; values for other tags are logged or rejected (`UnauthorizedTagMode`), and writes to tags that are not writable fail without reaching the node. A tag owned by name is bound to the TagId it is first published with, so another node cannot reuse that TagId. `readableTags` lists what a node may subscribe to besides its own tags.

## Observability and failover

The library publishes metrics on the `LunaLink` meter (connected nodes, batches, values, gaps, duplicates, resyncs, disconnects by reason, rejected Hello attempts by reason, writes by status, events, ack latency, outbox depth, bytes and age, history backlog) and spans on the `LunaLink` activity source. Add them to OpenTelemetry with `AddMeter("LunaLink")` and `AddSource("LunaLink")`. `LunaLinkServerHealthCheck` and `LunaLinkClientHealthCheck` plug into ASP.NET Core health checks, and `LunaLinkNodeTracker.GetAllNodeStatuses()` reports each node's state and last disconnect reason.

For failover, run two masters with `EnableFailoverLeases = true`, a distinct `MasterId` each and the same `InboxPath` on shared storage (or your own `ILunaLinkInboxStore`). Give nodes both addresses in `MasterEndpoints`. Only the master holding a node's lease accepts it; when it stops, the node moves to the other one and continues from the last processed sequence.

## Conformance

`lunalink-conformance` checks any LunaLink implementation against the specification and prints a pass/fail report:

```shell
dotnet run --project tools/LunaLink.Conformance -- master --host 10.0.0.10 --port 7788 --token <token>
dotnet run --project tools/LunaLink.Conformance -- node --port 7788 --token <token>
dotnet run --project tools/LunaLink.Conformance -- self-test
```

In `master` mode the tool plays a node against your master; in `node` mode it plays a master and waits for your node to connect. CI runs the suite against this library and the ESP32 node. See [tools/LunaLink.Conformance](https://github.com/lunasoft-llc/lunalink/tree/main/tools/LunaLink.Conformance), the [Wireshark dissector](https://github.com/lunasoft-llc/lunalink/tree/main/tools/wireshark) and the [fuzz harness](https://github.com/lunasoft-llc/lunalink/tree/main/tools/LunaLink.Fuzz).

## Data model

Supported data types:

`Bool`, `Int16`, `UInt16`, `Int32`, `UInt32`, `Float32`, `Float64`, `String`, `Enum`, `Json`, and with `arrays-v1` also `Int64Array`, `Float64Array`, `StringArray` and `Blob`.

Quality states:

`Good`, `Bad`, `Uncertain`, and `NotConnected`.

The protocol also supports:

- point-in-time snapshots;
- device and tag inventory;
- subscription filtering;
- master-to-node remote writes with results;
- node heartbeat and health telemetry;
- ordered history synchronization;
- live client reconfiguration.

## Remote write recovery

`LunaLinkNodeTracker.SendWriteCommandWithResultAsync` returns a `TagWriteAckMessage` with a `CommandId` and a `Status` of `Succeeded`, `Failed`, `Expired`, or `Unknown`. The existing `SendWriteCommandAsync` returns `true` when the node confirms success.

The master assigns a command ID when omitted and defaults `ExpiresAtMs` to 30 seconds after sending. Set an explicit Unix timestamp in milliseconds to choose another deadline. A node rejects a previously unseen command whose deadline has passed.

```csharp
var commandId = Guid.NewGuid().ToString("N");
var command = new TagWriteCmdMessage
{
    CommandId = commandId,
    TagId = LunaLinkSerializer.GuidToBytes(tagId),
    DataType = (byte)LunaLinkDataType.Bool,
    ValueBytes = LunaLinkValueEncoder.Encode(true, LunaLinkDataType.Bool),
    ExpiresAtMs = DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds()
};
var result = await tracker.SendWriteCommandWithResultAsync(nodeId, command, ct);

// After reconnecting, query the original command without executing it again.
var recovered = await tracker.QueryWriteResultAsync(nodeId, commandId, ct);
```

The node records `Unknown` in SQLite before invoking the write callback and saves the final result afterward. Receiving the same command ID returns its stored status. Preserve the command ID on the master when recovery must survive a master restart.

`Unknown` can mean an unavailable node, an acknowledgement timeout, an unrecognized command ID, or an interrupted execution whose result could not be persisted. Resolve an unknown outcome through device feedback before issuing another command. The master waits five seconds for a write acknowledgement and performs no automatic command retry.

Keep the node's command database across restarts. Each node instance should have its own `CommandStatePath`. This database also holds the automatically generated node identity. Explicitly configured `NodeId` values take precedence.

Command recovery requires upgraded master and node versions. Legacy commands without a command ID follow the existing callback path.

## Constrained nodes

A node can tell the master what it is able to receive. This is how small devices, such as microcontroller-based nodes, avoid needing an LZ4 decoder or a 4 MiB receive buffer.

```json
{
  "LunaLink": {
    "MasterHost": "10.0.0.10",
    "AcceptCompressedFrames": false,
    "MaxReceivePayloadBytes": 1024
  }
}
```

The node sends `no-compression` and `max-payload=1024` in its Hello. The master confirms with `caps-v1` and from then on:

- never compresses a frame for that node;
- splits snapshots and broadcasts into frames that fit the limit;
- does not send a write command that cannot fit, and reports it as `Failed`.

Both sides need LunaLink 1.1 or later. If a node requests these limits and the master is older, the node logs a warning, because the older master ignores the request.

## Reliability guarantees

- A node sequence is persisted with each outbox batch.
- The master detects duplicates and missing sequences persistently.
- A batch remains queued until its application acknowledgement is received.
- Corrupt outbox databases are quarantined instead of silently reused.
- Reconnect and replay preserve ordering during normal recovery.
- Full-state resync resolves large or unavailable sequence gaps.
- Delivery to your master callback is at least once: a batch can be delivered again if the master stops between processing and recording it. Keep processing idempotent, for example keyed by tag and timestamp, or implement `ILunaLinkTransactionalInbox` on your inbox store to commit values and sequence in one transaction (exactly once).
- Events are deduplicated by event ID on the master.

These guarantees cover LunaLink transport. Your callback implementation remains responsible for application-specific persistence and business validation.

## Package dependencies

- [MessagePack](https://www.nuget.org/packages/MessagePack/) - binary serialization
- [K4os.Compression.LZ4](https://www.nuget.org/packages/K4os.Compression.LZ4/) - payload compression
- [Microsoft.Data.Sqlite](https://www.nuget.org/packages/Microsoft.Data.Sqlite/) - persistent outbox storage
- Microsoft.Extensions abstractions - hosting, logging, options, dependency injection and health checks

## Support

- Source and issues: [github.com/lunasoft-llc/lunalink](https://github.com/lunasoft-llc/lunalink)
- Lunasoft SCADA: [lunasoft.az](https://lunasoft.az)
- Package: [NuGet.org](https://www.nuget.org/packages/LunaLink/)
- Examples: [LunaLink Examples](https://github.com/lunasoft-llc/lunalink-examples)

When reporting a problem, include the LunaLink version, operating system, .NET version, node/master role, and relevant sanitized logs. Never publish authentication tokens or private certificates.

## License

LunaLink is released under the [MIT License](https://github.com/lunasoft-llc/lunalink/blob/main/LICENSE). Copyright (c) 2026 Sarvin Aliyev (lunasoft.az).
