# LunaLink

**Reliable node-to-master communication for .NET industrial systems.**

[![NuGet](https://img.shields.io/nuget/v/LunaLink?logo=nuget)](https://www.nuget.org/packages/LunaLink/)
[![NuGet Downloads](https://img.shields.io/nuget/dt/LunaLink?logo=nuget)](https://www.nuget.org/packages/LunaLink/)
[![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)](https://dotnet.microsoft.com/)
[![License](https://img.shields.io/badge/license-proprietary-blue)](LICENSE.txt)

LunaLink is a compact binary protocol and .NET library for moving real-time tag data between distributed edge nodes and a central master. It is designed for SCADA, industrial IoT, telemetry, and unreliable or bandwidth-constrained networks.

It powers communication inside [Lunasoft SCADA](https://lunasoft.az/en/products/luna-scada) and can also be embedded in any .NET application.

## Why LunaLink?

- **Reliable delivery** - persistent SQLite outbox, ordered replay, acknowledgements, duplicate detection, and sequence-gap recovery.
- **Efficient transport** - MessagePack serialization with automatic LZ4 compression.
- **Industrial data model** - typed values, timestamps, quality codes, tag inventory, snapshots, history, and remote writes.
- **Resilient connections** - automatic reconnect, heartbeat telemetry, health tracking, and backlog collapse through a full-state baseline.
- **Secure by design** - authentication token, TLS 1.3, optional mutual TLS, and local RSA-signed license validation.
- **Host-friendly** - server and client run as standard `BackgroundService` components with dependency injection and structured logging.

## Install

```shell
dotnet add package LunaLink
```

LunaLink currently targets **.NET 10**.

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

    public Task ProcessDataPointAsync(
        Guid tagId,
        string? tagName,
        object? value,
        LunaLinkQuality quality,
        DateTimeOffset timestamp,
        LunaLinkDataType dataType)
    {
        Console.WriteLine($"{tagName ?? tagId.ToString()} = {value} [{quality}]");
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(
        IEnumerable<Guid>? tagIds,
        CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());
}
```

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
| `CommandStatePath` | `null` | Node | SQLite file for node identity and write results. Defaults to `commands.db` under `SCADA_DATA_DIR`, or local application data / `LunaLink` |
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
| `LicenseKey` | `null` | Node | Optional LunaLink license key |

See [`LunaLinkOptions.cs`](LunaLinkOptions.cs) for the complete current option set.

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

## Data model

Supported data types:

`Bool`, `Int16`, `UInt16`, `Int32`, `UInt32`, `Float32`, `Float64`, `String`, `Enum`, and `Json`.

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

Command recovery requires upgraded master and node versions. Legacy commands without a command ID follow the existing callback path. The current nine reliability tests cover outbox and inbox behavior. Disconnect-after-execution and restart recovery acceptance tests are still pending.

## Reliability guarantees

- A node sequence is persisted with each outbox batch.
- The master detects duplicates and missing sequences persistently.
- A batch remains queued until its application acknowledgement is received.
- Corrupt outbox databases are quarantined instead of silently reused.
- Reconnect and replay preserve ordering during normal recovery.
- Full-state resync resolves large or unavailable sequence gaps.

These guarantees cover LunaLink transport. Your callback implementation remains responsible for application-specific persistence and business validation.

## Licensing

| Mode | Unique tags | Persistent offline outbox | Cost |
|---|---:|---|---|
| Freemium | 50 | No | Free |
| Licensed | Unlimited | Yes | License required |

LunaLink supports local RSA-signed keys and periodic online validation. If the licensing service is temporarily unavailable after a successful validation, a grace period applies.

Visit [lunasoft.az](https://lunasoft.az) for licensing information.

## Package dependencies

- [MessagePack](https://www.nuget.org/packages/MessagePack/) - binary serialization
- [K4os.Compression.LZ4](https://www.nuget.org/packages/K4os.Compression.LZ4/) - payload compression
- [Microsoft.Data.Sqlite](https://www.nuget.org/packages/Microsoft.Data.Sqlite/) - persistent outbox storage
- Microsoft.Extensions abstractions - hosting, logging, options, and dependency injection

## Support

- Product and licensing: [lunasoft.az](https://lunasoft.az)
- Package: [NuGet.org](https://www.nuget.org/packages/LunaLink/)
- Official examples and example issues: [LunaLink Examples](https://github.com/lunasoft-llc/lunalink-examples)
- Source and issue tracking: [GitHub](https://github.com/lunasoft-llc/lunalink)

When reporting a problem, include the LunaLink version, operating system, .NET version, node/master role, and relevant sanitized logs. Never publish authentication tokens, license keys, or private certificates.

## License

Copyright (c) 2025-2026 LunaSoft. All rights reserved.

LunaLink is distributed under a proprietary license. See [`LICENSE.txt`](LICENSE.txt).
