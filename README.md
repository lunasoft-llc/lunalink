# LunaLink

**LunaLink** is a lightweight, high-performance, binary-protocol communication library for **node-to-master** data synchronization in SCADA, industrial IoT, and edge computing environments. It enables secure, reliable, and bandwidth-efficient real-time data streaming between distributed edge **Nodes** (clients) and a central **Master** (server).

[![NuGet](https://img.shields.io/nuget/v/LunaLink)](https://www.nuget.org/packages/LunaLink/)
[![Target](https://img.shields.io/badge/.NET-10.0-512BD4)](https://dotnet.microsoft.com/)
[![License](https://img.shields.io/badge/license-LunaSoft-blue)](LICENSE.txt)

Developed by [LunaSoft](https://lunasoft.az)

---

## Table of Contents

- [Overview](#overview)
- [Quick Start](#quick-start)
  - [Install](#install)
  - [Master Server (2 minutes)](#master-server-2-minutes)
  - [Edge Node (2 minutes)](#edge-node-2-minutes)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Configuration](#configuration)
  - [appsettings.json](#appsettingsjson)
  - [Options Reference](#options-reference)
- [Protocol Specification](#protocol-specification)
  - [Frame Format](#frame-format)
  - [Message Types](#message-types)
  - [Connection Lifecycle](#connection-lifecycle)
  - [Data Flow](#data-flow)
- [API Reference](#api-reference)
  - [Interfaces](#interfaces)
  - [Key Classes](#key-classes)
  - [Enums](#enums)
- [Advanced Usage](#advanced-usage)
  - [Offline Outbox](#offline-outbox)
  - [Subscription Filtering](#subscription-filtering)
  - [Snapshot Synchronization](#snapshot-synchronization)
  - [Remote Tag Write](#remote-tag-write)
  - [TLS / mTLS Security](#tls--mtls-security)
  - [Heartbeat & Health Telemetry](#heartbeat--health-telemetry)
  - [License Validation](#license-validation)
- [Licensing](#licensing)
- [Dependencies](#dependencies)
- [License](#license)

---

## Overview

LunaLink solves a fundamental problem in distributed SCADA and IIoT systems: **how to reliably and efficiently stream real-time tag data from hundreds of edge devices to a central master, over potentially unreliable or low-bandwidth networks.**

The library implements a custom binary TCP protocol with the following design principles:

- **Bandwidth efficiency** — MessagePack binary serialization with automatic LZ4 compression for payloads over 256 bytes.
- **Reliability** — CRC-16 integrity checks, sequence-based ACK tracking, and automatic reconnection with offline buffering.
- **Security** — Optional TLS 1.3 encryption with mutual TLS (mTLS) support.
- **Resilience** — SQLite-backed outbox on edge nodes buffers data during disconnection and replays it on reconnect.
- **Real-time** — Sub-millisecond serialization, heartbeat-based health monitoring, and subscription-based filtering.

LunaLink is the communication backbone of the [LunaSoft SCADA](https://lunasoft.az) platform, but it is published as an independent NuGet package so you can integrate it into any .NET application.

---

## Quick Start

### Install

```shell
dotnet add package LunaLink
```

### Master Server (2 minutes)

The **Master** is the central server that listens for incoming TCP connections from edge Nodes. It receives tag data, handles subscriptions, and can send write commands back to nodes.

**1. Implement the callback interface:**

```csharp
using LunaLink;

public class MyServerCallback : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        Console.WriteLine($"Node '{nodeName}' connected from {remoteEndpoint}");
        // Persist node registration, update database, etc.
        return Task.CompletedTask;
    }

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        Console.WriteLine($"Tag {tagId} ({tagName}): {value} [Quality: {quality}]");
        // Store in historian, evaluate alarms, update HMI, etc.
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        // Return current state of requested tags (or all tags if tagIds is null)
        return Task.FromResult(new List<LunaLinkTagSnapshot>());
    }
}
```

**2. Register services in your DI container:**

```csharp
builder.Services.Configure<LunaLinkOptions>(
    builder.Configuration.GetSection("LunaLink"));
builder.Services.AddSingleton<LunaLinkNodeTracker>();
builder.Services.AddSingleton<ILunaLinkServerCallback, MyServerCallback>();
builder.Services.AddHostedService<LunaLinkServer>();
```

That's it. The [`LunaLinkServer`](LunaLink/LunaLinkServer.cs) runs as an `IHostedService` (background service) and will start listening on the configured port when your application starts.

### Edge Node (2 minutes)

The **Node** is an edge client that connects to the Master and streams tag data. It handles automatic reconnection, offline buffering, and heartbeat reporting.

**1. Implement the callback interface:**

```csharp
public class MyNodeCallback : ILunaLinkClientCallback
{
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        // Return current values of local tags
        return Task.FromResult(new List<LunaLinkTagSnapshot>());
    }

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        Console.WriteLine($"Data from master: {tagId} = {value}");
        // Handle remote data (e.g., forwarded from another node)
        return Task.CompletedTask;
    }

    public Task<bool> WriteTagAsync(Guid tagId, string? tagName, object? value, CancellationToken ct)
    {
        Console.WriteLine($"Write command received: {tagId} = {value}");
        // Write to local PLC, device register, etc.
        // Return true if successful, false if rejected
        return Task.FromResult(true);
    }

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct)
    {
        // Return number of locally connected devices (for heartbeat telemetry)
        return Task.FromResult(0);
    }
}
```

**2. Register services in your DI container:**

```csharp
builder.Services.Configure<LunaLinkOptions>(
    builder.Configuration.GetSection("LunaLink"));
builder.Services.AddSingleton<LunaLinkOutbox>();
builder.Services.AddSingleton<ILunaLinkClientCallback, MyNodeCallback>();
builder.Services.AddSingleton<LunaLinkClient>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<LunaLinkClient>());
builder.Services.AddSingleton<ILunaLinkClient>(sp => sp.GetRequiredService<LunaLinkClient>());
```

**3. Stream tag data to the Master:**

```csharp
public class MyService
{
    private readonly ILunaLinkClient _client;

    public MyService(ILunaLinkClient client) => _client = client;

    public async Task SendDataAsync()
    {
        await _client.SendTagDeltaAsync(new[]
        {
            (
                tagId: Guid.NewGuid(),
                tagName: "Temperature_Sensor_1",
                value: 24.5,
                quality: LunaLinkQuality.Good,
                timestamp: DateTimeOffset.UtcNow,
                dataType: LunaLinkDataType.Float64
            ),
            (
                tagId: Guid.NewGuid(),
                tagName: "Pressure_Valve_3",
                value: 101.3,
                quality: LunaLinkQuality.Good,
                timestamp: DateTimeOffset.UtcNow,
                dataType: LunaLinkDataType.Float32
            )
        });
    }
}
```

---

## Key Features

| Feature | Description |
|---------|-------------|
| **Binary TCP Protocol** | Custom frame format with 15-byte header, CRC-16/CCITT-FALSE integrity, max 4 MB payload |
| **MessagePack Serialization** | Compact binary encoding — far more efficient than JSON or XML |
| **LZ4 Compression** | Auto-compressed when payload exceeds 256 bytes; ideal for low-bandwidth links |
| **TLS 1.3 Encryption** | Optional, with mutual TLS (mTLS) and X.509 certificate support |
| **Durable Outbox** | Every accepted delta is written to SQLite before network transmission, then deleted only after Master acknowledgement |
| **Subscription Filtering** | Nodes subscribe to specific tags; master only forwards relevant updates, reducing bandwidth |
| **Snapshot Sync** | On connect, nodes request full state snapshot to prevent data divergence after reconnection |
| **Remote Write** | Master can write tag values to remote nodes (PLC register writes, actuator commands, etc.) |
| **Heartbeat & Health** | 5-second heartbeat with CPU, memory, and device-count telemetry for node health monitoring |
| **Reliable Delivery** | Per-node monotonic sequence, application-level ACK, idempotent duplicate handling, ordered replay, and exponential-backoff retry |
| **Hosted Services** | Integrates as `BackgroundService` — zero boilerplate for hosting in ASP.NET Core or console apps |
| **License Enforcement** | Freemium model with local RSA-signed key verification and periodic online validation |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        MASTER (Server)                       │
│                                                              │
│  ┌──────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │ LunaLinkServer│  │ LunaLinkNodeTracker│  │ ILunaLinkServer│  │
│  │ (Background-  │──│ (Node registry,  │──│ Callback       │  │
│  │  Service)     │  │  subscriptions,  │  │ (Your app)    │  │
│  │  TCP Listener │  │  write routing)  │  │               │  │
│  └──────────────┘  └──────────────────┘  └───────────────┘  │
│         │                                                     │
│         │  TLS (optional)                                     │
│         ▼                                                     │
│  ┌──────────────────────────────────────────────────────┐     │
│  │           LunaLinkConnection (per node)               │     │
│  │  Reader Loop  │  Writer Loop  │  ACK Tracking        │     │
│  └──────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
         │
         │  TCP (binary frames)
         │
┌─────────────────────────────────────────────────────────────┐
│                      NODE (Client)                           │
│                                                              │
│  ┌──────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │ LunaLinkClient│  │  LunaLinkOutbox   │  │ ILunaLinkClient│  │
│  │ (Background-  │──│ (SQLite offline   │──│ Callback       │  │
│  │  Service)     │  │  buffer)          │  │ (Your app)    │  │
│  │  Auto-reconnect│  └──────────────────┘  │               │  │
│  └──────────────┘                          └───────────────┘  │
│         │                                                     │
│         ▼                                                     │
│  ┌──────────────────────────────────────────────────────┐     │
│  │           LunaLinkConnection (to master)               │     │
│  └──────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
```

### Connection Lifecycle

1. **Connect** — Node opens TCP connection to Master (optionally over TLS 1.3).
2. **Hello Handshake** — Node sends a [`HelloMessage`](LunaLink/LunaLinkMessages.cs:7) with its ID, name, version, capabilities, and optional auth token. Master responds with [`HelloAckMessage`](LunaLink/LunaLinkMessages.cs:19) confirming acceptance or rejection.
3. **Snapshot Sync** — Node requests a full state snapshot from the Master to synchronize any missed updates.
4. **Steady State** — Node streams tag deltas, Master forwards relevant data to subscribed nodes, heartbeats flow every 5 seconds.
5. **Disconnect** — On connection loss, the Node enters reconnection loop; the Outbox buffers all outgoing deltas.
6. **Reconnect** — Node reconnects, re-registers, replays the Outbox, and requests a fresh snapshot.

---

## Configuration

### appsettings.json

```json
{
  "LunaLink": {
    "Port": 7788,
    "UseTls": false,
    "AuthToken": "your-secret-token",
    "LicenseKey": "LUNA-RSA.eyJwcm9kIjoibHV...",
    "MasterHost": "192.168.1.100",
    "NodeId": "50e41793-181a-45c1-90a6-10499fa69b3f",
    "NodeName": "Edge-Node-01",
    "ReconnectDelaySeconds": 5,
    "AckTimeoutSeconds": 5,
    "MaxRetryDelaySeconds": 60,
    "OutboxReplayCollapseThreshold": 1024,
    "OutboxMaxBytes": 536870912,
    "OutboxRetentionDays": 7,
    "CertificatePath": "certs/server.pfx",
    "CertificatePassword": "secret",
    "ClientCertificateRequired": false,
    "ValidateServerCertificate": true,
    "ClientCertificatePath": "certs/client.pfx",
    "ClientCertificatePassword": "secret",
    "IsChaosMode": false
  }
}
```

### Options Reference

| Property | Default | Mode | Description |
|----------|---------|------|-------------|
| `Port` | `7788` | Both | TCP port for LunaLink communication |
| `UseTls` | `false` | Both | Enable TLS 1.3 encryption |
| `AuthToken` | `null` | Both | Authentication token for node registration validation |
| `LicenseKey` | `null` | Client | License key from [lunasoft.az](https://lunasoft.az) |
| `MasterHost` | `null` | Client | Master server hostname or IP address |
| `NodeId` | `Guid.NewGuid()` | Client | Unique identifier for this node |
| `NodeName` | `MachineName` | Client | Human-readable node name for identification |
| `ReconnectDelaySeconds` | `5` | Client | Delay between reconnection attempts (seconds) |
| `AckTimeoutSeconds` | `5` | Client | Maximum wait for the Master's application-level tag-delta acknowledgement |
| `MaxRetryDelaySeconds` | `60` | Client | Upper bound for exponential retry backoff |
| `OutboxReplayCollapseThreshold` | `1024` | Client | Pending batch count that triggers an acknowledged full-state baseline and removes superseded historical deltas; set to `0` to retain every batch |
| `OutboxMaxBytes` | `536870912` | Client | Maximum outbox database size; new batches are rejected when the limit is reached |
| `OutboxRetentionDays` | `7` | Client | Maximum pending-data age before expired records are moved to quarantine |
| `CertificatePath` | `null` | Server | Path to server .pfx certificate for TLS |
| `CertificatePassword` | `null` | Server | Password for the server certificate file |
| `ClientCertificateRequired` | `false` | Server | Require client certificate (mTLS) |
| `ValidateServerCertificate` | `true` | Client | Validate the master's TLS certificate |
| `ClientCertificatePath` | `null` | Client | Path to client .pfx certificate for mTLS |
| `ClientCertificatePassword` | `null` | Client | Password for the client certificate file |
| `IsChaosMode` | `false` | Client | Enable chaos testing (periodic forced disconnects) |

---

## Protocol Specification

### Frame Format

Every LunaLink message is encapsulated in a binary frame with a **15-byte header**, a variable-length payload, and a **2-byte CRC-16/CCITT-FALSE** trailer.

```
Byte:   0        1        2        3        4    5    6    7        8        9       10       11       12       13       14
       ┌────────┬────────┬────────┬────────┬────┬────┬────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┐
       │     Magic "LLNK" (4B)     │ Ver │Type│Flags│        Sequence Number (4B, BE)       │        Payload Length (4B, BE)       │
       └────────┴────────┴────────┴────────┴────┴────┴────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┘
       │                                                                                                                         │
       │                          Payload (variable, MessagePack + optional LZ4 compression)                                     │
       │                                                                                                                         │
       └─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
       │                         CRC-16/CCITT-FALSE (2B, BE)                                                                     │
       └─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

**Header fields:**

| Offset | Size | Field | Description |
|--------|------|-------|-------------|
| 0 | 4 | Magic | Magic bytes `0x4C4C4E4B` ("LLNK") — used for frame validation |
| 4 | 1 | Version | Protocol version (currently `1`) |
| 5 | 1 | Message Type | Identifies the message type (see table below) |
| 6 | 1 | Flags | Bitmask flags: `Compressed (1)`, `RequiresAck (2)`, `IsFragment (4)` |
| 7 | 4 | Sequence Number | Monotonically increasing sequence number (big-endian) |
| 11 | 4 | Payload Length | Length of payload in bytes (big-endian, max 4 MB) |

**Trailer:**

| Offset | Size | Field | Description |
|--------|------|-------|-------------|
| 15 + PayloadLen | 2 | CRC-16 | CRC-16/CCITT-FALSE checksum over header + payload (big-endian) |

**Payload processing:**

1. The payload is serialized using **MessagePack** (compact binary JSON alternative).
2. If the raw payload exceeds **256 bytes**, the library automatically attempts **LZ4 compression**. If compression reduces the size, the `Compressed` flag is set.
3. On the receiving end, the `Compressed` flag is checked and the payload is decompressed before deserialization.

**Maximum frame size:** 15 (header) + 4,194,304 (payload) + 2 (CRC) = **4,194,321 bytes (~4 MB)**.

### Message Types

| Type | Code | Direction | Payload | Description |
|------|------|-----------|---------|-------------|
| `Hello` | `0x01` | Node → Master | [`HelloMessage`](LunaLink/LunaLinkMessages.cs:7) | Node registration handshake — sends ID, name, version, capabilities, auth token |
| `HelloAck` | `0x02` | Master → Node | [`HelloAckMessage`](LunaLink/LunaLinkMessages.cs:19) | Registration response — accepts or rejects with reason, provides server time and heartbeat interval |
| `TagDelta` | `0x03` | Both | [`TagDeltaMessage`](LunaLink/LunaLinkMessages.cs:30) | Batch of tag value updates — the core data message |
| `TagWriteCmd` | `0x04` | Master → Node | [`TagWriteCmdMessage`](LunaLink/LunaLinkMessages.cs:49) | Remote write command — master instructs node to write a value to a local device |
| `TagWriteAck` | `0x05` | Node → Master | [`TagWriteAckMessage`](LunaLink/LunaLinkMessages.cs:60) | Write acknowledgement — confirms success or failure of a remote write |
| `Heartbeat` | `0x06` | Node → Master | [`HeartbeatMessage`](LunaLink/LunaLinkMessages.cs:69) | Health telemetry — CPU%, memory, connected device count |
| `HeartbeatAck` | `0x07` | Master → Node | [`HeartbeatAckMessage`](LunaLink/LunaLinkMessages.cs:79) | Heartbeat response — provides server timestamp |
| `SnapshotReq` | `0x08` | Node → Master | [`SnapshotReqMessage`](LunaLink/LunaLinkMessages.cs:86) | State synchronization request — optionally filtered by tag IDs |
| `SnapshotResp` | `0x09` | Master → Node | [`SnapshotRespMessage`](LunaLink/LunaLinkMessages.cs:93) | Full state snapshot — array of current tag values |
| `Subscribe` | `0x0A` | Node → Master | [`SubscribeMessage`](LunaLink/LunaLinkMessages.cs:101) | Tag subscription — node declares which tags it wants to receive |
| `Error` | `0x0B` | Both | [`ErrorMessage`](LunaLink/LunaLinkMessages.cs:108) | Error notification with code and message |
| `Ping` | `0x0C` | Both | [`PingMessage`](LunaLink/LunaLinkMessages.cs:116) | RTT measurement request |
| `Pong` | `0x0D` | Both | [`PongMessage`](LunaLink/LunaLinkMessages.cs:121) | RTT measurement response with echo and server timestamps |
| `Ack` | `0x0E` | Both | [`AckMessage`](LunaLink/LunaLinkMessages.cs:129) | Reliable delivery acknowledgement — confirms receipt of a specific sequence number |

`TagDeltaAck` (`0x0F`, Master to Node) is the application-level acknowledgement for a tag-delta sequence. Its payload reports whether the batch was accepted, already processed as a duplicate, or rejected because a different sequence is expected.

### Connection Lifecycle (Detailed)

```
Node                                    Master
  │                                       │
  │  ─── TCP Connect ──────────────────►  │
  │                                       │
  │  ─── Hello (0x01) ─────────────────►  │  Node identifies itself
  │                                       │  Server validates auth token
  │  ◄── HelloAck (0x02) ─────────────── │  Accepted or rejected
  │                                       │
  │  ─── SnapshotReq (0x08) ────────────► │  Request current state
  │  ◄── SnapshotResp (0x09) ──────────── │  Full tag state snapshot
  │                                       │
  │  ─── Subscribe (0x0A) ──────────────► │  Declare tag interests
  │                                       │
  │  ─── TagDelta (0x03) ───────────────► │  Stream tag updates
  │  ◄── TagDelta (0x03) ──────────────── │  Receive relevant updates
  │                                       │
  │  ─── Heartbeat (0x06) ──────────────► │  Every 5 seconds
  │  ◄── HeartbeatAck (0x07) ──────────── │
  │                                       │
  │  ◄── TagWriteCmd (0x04) ───────────── │  Master writes to node
  │  ─── TagWriteAck (0x05) ────────────► │  Success/failure response
  │                                       │
  │  ─── Ping (0x0C) ───────────────────► │  RTT measurement
  │  ◄── Pong (0x0D) ──────────────────── │
  │                                       │
  │  ─── [DISCONNECT] ──────────────────► │
  │  ─── [RECONNECT] ───────────────────► │  Auto-reconnect with outbox replay
  │                                       │
```

### Data Flow

#### Tag Data Streaming (Node → Master)

1. Your application calls [`ILunaLinkClient.SendTagDeltaAsync()`](LunaLink/ILunaLinkClient.cs:11) with one or more tag updates.
2. Each tag value is encoded into a compact binary representation using [`LunaLinkValueEncoder`](LunaLink/LunaLinkValueEncoder.cs) — booleans become 1 byte, integers become 2–4 bytes, floats become 4–8 bytes, strings become UTF-8 bytes.
3. The batch is serialized with MessagePack into a [`TagDeltaMessage`](LunaLink/LunaLinkMessages.cs:30).
4. If the serialized payload exceeds 256 bytes, LZ4 compression is attempted automatically.
5. The frame is sent over TCP. If the `RequiresAck` flag is set, the sender waits up to 3 seconds for an acknowledgement.
6. On the Master, the frame is validated (CRC, magic bytes), decompressed if needed, deserialized, and forwarded to your [`ILunaLinkServerCallback.ProcessDataPointAsync()`](LunaLink/ILunaLinkServerCallback.cs:11) implementation.
7. The Master also broadcasts the delta to other connected nodes whose subscriptions match the updated tags.

#### Remote Write (Master → Node)

1. The Master calls [`LunaLinkNodeTracker.SendWriteCommandAsync()`](LunaLink/LunaLinkNodeTracker.cs:75) targeting a specific node.
2. A [`TagWriteCmdMessage`](LunaLink/LunaLinkMessages.cs:49) is serialized and sent to the node.
3. The node receives the command and invokes [`ILunaLinkClientCallback.WriteTagAsync()`](LunaLink/ILunaLinkClientCallback.cs:22) — your implementation writes the value to the local device (PLC, actuator, etc.).
4. The node responds with a [`TagWriteAckMessage`](LunaLink/LunaLinkMessages.cs:60) indicating success or failure.
5. The Master resolves the pending write and returns the result.

#### Offline Outbox (Node)

1. Every accepted tag-delta batch is committed to [`LunaLinkOutbox`](LunaLink/LunaLinkOutbox.cs) before it is eligible for network transmission.
2. The outbox assigns a persistent, monotonically increasing sequence number for the node.
3. The client sends one sequence batch at a time and waits for `TagDeltaAck`; missing acknowledgements are retried with exponential backoff.
4. After reconnect, pending batches are replayed in sequence order; timestamps remain intact inside each batch.
5. The Master persists the last processed sequence per node, accepts duplicates idempotently, and rejects sequence gaps with the expected sequence number.
6. A batch is removed only after an accepted application acknowledgement. Duplicate acknowledgements also safely complete a replayed batch.
7. If retention or quarantine makes the expected sequence unavailable, the Node automatically sends a full-state resync baseline; the Master applies it, advances the durable sequence, and ordered replay continues without database cleanup.

---

## API Reference

### Interfaces

| Interface | Implemented By | Key Methods |
|-----------|---------------|-------------|
| [`ILunaLinkServerCallback`](LunaLink/ILunaLinkServerCallback.cs) | Master application | `OnNodeHelloAsync` — called when a node registers; `ProcessDataPointAsync` — called for each incoming tag update; `GetSnapshotAsync` — called when a node requests state sync |
| [`ILunaLinkClientCallback`](LunaLink/ILunaLinkClientCallback.cs) | Node application | `GetSnapshotAsync` — return current local tag values; `ProcessDataPointAsync` — handle incoming data from master; `WriteTagAsync` — handle remote write commands; `GetConnectedDeviceCountAsync` — report local device count for heartbeat |
| [`ILunaLinkClient`](LunaLink/ILunaLinkClient.cs) | Node application (injected) | `IsConnected` — check connection status; `SendTagDeltaAsync` — stream tag updates to master |

### Key Classes

| Class | Description |
|-------|-------------|
| [`LunaLinkServer`](LunaLink/LunaLinkServer.cs) | Master `BackgroundService` — listens on TCP port, accepts incoming node connections, routes messages to callbacks |
| [`LunaLinkClient`](LunaLink/LunaLinkClient.cs) | Node `BackgroundService` — connects to master, streams deltas, handles reconnection, heartbeat, outbox replay, and license validation |
| [`LunaLinkConnection`](LunaLink/LunaLinkConnection.cs) | Single TCP connection with dual reader/writer loops, channel-based send queue, ACK tracking with timeout, and automatic CRC validation |
| [`LunaLinkNodeTracker`](LunaLink/LunaLinkNodeTracker.cs) | Master-side thread-safe node registry — tracks connections, manages subscriptions, routes write commands, broadcasts filtered deltas |
| [`LunaLinkOutbox`](LunaLink/LunaLinkOutbox.cs) | SQLite-backed offline buffer for edge nodes — persists deltas during disconnection, replays in order on reconnect |
| [`LunaLinkOptions`](LunaLink/LunaLinkOptions.cs) | Configuration options bound from `"LunaLink"` section — covers both server and client settings |
| [`LunaLinkFrame`](LunaLink/LunaLinkFrame.cs) | Binary frame structure with header serialization/deserialization, CRC-16/CCITT-FALSE computation and validation |
| [`LunaLinkSerializer`](LunaLink/LunaLinkSerializer.cs) | MessagePack serialization with automatic LZ4 compression when payload exceeds 256 bytes |
| [`LunaLinkValueEncoder`](LunaLink/LunaLinkValueEncoder.cs) | Compact binary encoding/decoding by data type — supports all numeric types, strings, enums, and JSON |
| [`LunaLinkTagSnapshot`](LunaLink/ILunaLinkClientCallback.cs:8) | Data transfer object representing a tag's full state: TagId, TagName, Value, Quality, Timestamp, DataType |

### Enums

**`LunaLinkDataType`** — Identifies the data type of a tag value for encoding/decoding.

| Value | Name | Description | Wire Size |
|-------|------|-------------|-----------|
| `0` | `Bool` | Boolean (true/false) | 1 byte |
| `1` | `Int16` | 16-bit signed integer | 2 bytes |
| `2` | `UInt16` | 16-bit unsigned integer | 2 bytes |
| `3` | `Int32` | 32-bit signed integer | 4 bytes |
| `4` | `UInt32` | 32-bit unsigned integer | 4 bytes |
| `5` | `Float32` | 32-bit IEEE 754 float | 4 bytes |
| `6` | `Float64` | 64-bit IEEE 754 double | 8 bytes |
| `7` | `String` | UTF-8 string | Variable |
| `8` | `Enum` | Enumeration value (string) | Variable |
| `9` | `Json` | JSON value (string) | Variable |

**`LunaLinkQuality`** — Indicates the quality status of a tag data point.

| Value | Name | Description |
|-------|------|-------------|
| `1` | `Good` | Data is valid and reliable |
| `2` | `Bad` | Data is invalid or erroneous |
| `3` | `Uncertain` | Data quality cannot be guaranteed |
| `4` | `NotConnected` | Source device is not connected |

**`LunaLinkFlags`** — Bitmask flags in the frame header.

| Value | Name | Description |
|-------|------|-------------|
| `0` | `None` | No special handling |
| `1` | `Compressed` | Payload is LZ4-compressed |
| `2` | `RequiresAck` | Sender expects an ACK for reliable delivery |
| `4` | `IsFragment` | Payload is part of a fragmented message |

**`LunaLinkMessageType`** — Identifies the message type in the frame header. See [Message Types](#message-types) for the complete list.

---

## Advanced Usage

### Offline Outbox

The [`LunaLinkOutbox`](LunaLink/LunaLinkOutbox.cs) is automatically initialized when the Node starts. It is a disk-first delivery journal, not only a disconnected-state buffer.

**Behavior:**
- The outbox database is created at `%LOCALAPPDATA%/LunaLink/outbox.db` (or the path specified by the `SCADA_DATA_DIR` environment variable).
- Each batch receives a persistent per-node sequence number and is replayed in sequence order after reconnect.
- Rows are deleted only after the Master confirms successful processing with `TagDeltaAck`.
- Missing acknowledgements use exponential backoff up to `MaxRetryDelaySeconds`.
- When pending batches reach `OutboxReplayCollapseThreshold`, the Node sends one acknowledged full-state baseline at the latest sequence and removes superseded batches only after the Master accepts it. The local historian remains the source for full-resolution history.
- The Master stores processed sequence state in `inbox.db`, ignores duplicate delivery, and reports sequence gaps through `LunaLinkNodeTracker` and `ILunaLinkServerCallback.OnSequenceGapAsync`.
- `OutboxMaxBytes` rejects newest writes when the configured disk ceiling is reached; `OutboxRetentionDays` moves expired rows into the quarantine table.
- SQLite integrity is checked at startup. A corrupt database is moved to the `quarantine` directory and a fresh outbox is created automatically.
- The outbox is only available in the **Licensed** mode (see [Licensing](#licensing)).

**Important:** Register `LunaLinkOutbox` as a singleton in your DI container so it persists across reconnection cycles.

### Subscription Filtering

Nodes can subscribe to specific tags to reduce bandwidth. The Master only forwards tag updates that match a node's active subscriptions.

```csharp
// On the Node side, the LunaLinkClient automatically sends a SubscribeMessage
// when you call the appropriate method. Subscriptions are managed by the
// LunaLinkNodeTracker on the Master side.
```

When the Master broadcasts a [`TagDeltaMessage`](LunaLink/LunaLinkMessages.cs:30), the [`LunaLinkNodeTracker.BroadcastTagDeltaAsync()`](LunaLink/LunaLinkNodeTracker.cs:126) method filters the deltas per node based on their registered subscriptions. Nodes with no matching subscriptions receive no data, conserving bandwidth.

### Snapshot Synchronization

When a Node connects (or reconnects), it requests a full state snapshot from the Master:

1. The Node sends a [`SnapshotReqMessage`](LunaLink/LunaLinkMessages.cs:86) — optionally filtered to specific tag IDs.
2. The Master calls your [`ILunaLinkServerCallback.GetSnapshotAsync()`](LunaLink/ILunaLinkServerCallback.cs:12) implementation.
3. Your implementation returns the current values of all requested tags (or all tags if `tagIds` is null).
4. The Master sends a [`SnapshotRespMessage`](LunaLink/LunaLinkMessages.cs:93) back to the Node.
5. The Node processes the snapshot through [`ILunaLinkClientCallback.GetSnapshotAsync()`](LunaLink/ILunaLinkClientCallback.cs:20) and [`ProcessDataPointAsync()`](LunaLink/ILunaLinkClientCallback.cs:21).

This ensures that after a reconnection, the Node's state is fully synchronized with the Master, preventing data divergence.

### Remote Tag Write

The Master can write tag values to remote edge nodes. This is useful for:

- Sending setpoints to remote PLCs
- Actuating valves or switches on edge devices
- Updating configuration parameters on remote nodes

**Master-side code:**

```csharp
public class MyMasterService
{
    private readonly LunaLinkNodeTracker _nodeTracker;

    public MyMasterService(LunaLinkNodeTracker nodeTracker)
    {
        _nodeTracker = nodeTracker;
    }

    public async Task WriteToNodeAsync(string nodeId, Guid tagId, object value, LunaLinkDataType dataType)
    {
        var cmd = new TagWriteCmdMessage
        {
            SeqRef = (uint)Random.Shared.Next(),
            TagId = LunaLinkSerializer.GuidToBytes(tagId),
            ValueBytes = LunaLinkValueEncoder.Encode(value, dataType),
            DataType = (byte)dataType,
            TagName = "MyTag"
        };

        bool success = await _nodeTracker.SendWriteCommandAsync(nodeId, cmd);
        Console.WriteLine(success ? "Write succeeded" : "Write failed");
    }
}
```

**Node-side handling:**

Your [`ILunaLinkClientCallback.WriteTagAsync()`](LunaLink/ILunaLinkClientCallback.cs:22) implementation receives the write command. Implement the actual device communication here (e.g., Modbus register write, OPC UA write, GPIO output).

### TLS / mTLS Security

LunaLink supports **TLS 1.3** encryption for all communication. Mutual TLS (mTLS) is also supported for certificate-based authentication.

**Server-side (Master):**

```json
{
  "LunaLink": {
    "UseTls": true,
    "CertificatePath": "certs/server.pfx",
    "CertificatePassword": "your-password",
    "ClientCertificateRequired": true
  }
}
```

**Client-side (Node):**

```json
{
  "LunaLink": {
    "UseTls": true,
    "ValidateServerCertificate": true,
    "ClientCertificatePath": "certs/client.pfx",
    "ClientCertificatePassword": "your-password"
  }
}
```

When `ClientCertificateRequired` is `true` on the server, the node must present a valid client certificate (mTLS). The server validates the client certificate using the configured certificate validation callback.

### Heartbeat & Health Telemetry

The Node sends a [`HeartbeatMessage`](LunaLink/LunaLinkMessages.cs:69) every **5 seconds** containing:

- **Timestamp** — UTC millisecond timestamp
- **ConnectedDeviceCount** — number of locally connected devices (reported by your callback)
- **CpuPercent** — current CPU utilization of the edge device
- **AvailableMemoryBytes** — available memory on the edge device

The Master responds with a [`HeartbeatAckMessage`](LunaLink/LunaLinkMessages.cs:79) containing the server's current timestamp, which the Node can use for clock synchronization.

The Master's [`LunaLinkNodeTracker`](LunaLink/LunaLinkNodeTracker.cs) stores the latest heartbeat data for each connected node, accessible via [`GetAllNodes()`](LunaLink/LunaLinkNodeTracker.cs:64) or [`GetNode()`](LunaLink/LunaLinkNodeTracker.cs:67).

### License Validation

The [`LunaLinkClient`](LunaLink/LunaLinkClient.cs) runs a periodic license validation loop that:

1. On startup, validates the license key locally using RSA-signed key verification (keys starting with `LUNA-RSA.` are verified offline without internet).
2. Every **12 hours**, performs an online validation against the LunaSoft licensing server.
3. Provides a **7-day grace period** if the licensing server is unreachable — the node continues to operate normally during this period.
4. If the license is invalid or expired, the client logs a warning and stops sending tag data.

The license state is checked before sending each tag delta. In **Freemium mode** (no license key), the client enforces a limit of **50 unique tags**.

---

## Licensing

LunaLink uses a **hybrid freemium model**:

| Mode | Tag Limit | Offline Outbox | Cost |
|------|-----------|----------------|------|
| **Freemium** | 50 unique tags | Disabled | Free |
| **Licensed** | Unlimited | Enabled (SQLite) | Requires key |

**Get a free 14-day trial key** at [lunasoft.az](https://lunasoft.az) → Login → "Lisenziya Satın Al" → "Pulsuz Sınaq Versiyası" → select `lunalink`.

License validation occurs every 12 hours with a **7-day grace period** if the server is unreachable. Offline RSA-signed keys (`LUNA-RSA.`) are also supported and verified locally without internet connectivity.

---

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `MessagePack` | 3.1.7 | Binary serialization — compact and fast alternative to JSON/XML |
| `K4os.Compression.LZ4` | 1.3.8 | LZ4 compression for payloads exceeding 256 bytes |
| `Microsoft.Data.Sqlite` | 10.0.5 | SQLite database for the offline outbox |
| `SQLitePCLRaw.lib.e_sqlite3` | 3.50.3 | Native SQLite binaries |
| `Microsoft.Extensions.Hosting.Abstractions` | 10.0.5 | `BackgroundService` base class for server and client |
| `Microsoft.Extensions.Logging.Abstractions` | 10.0.5 | Logging abstractions |
| `Microsoft.Extensions.Options` | 10.0.5 | Options pattern for configuration binding |
| `Microsoft.Extensions.DependencyInjection.Abstractions` | 10.0.5 | Dependency injection abstractions |

---

## License

Copyright © 2025-2026 **LunaSoft**. All rights reserved.

This software is licensed under a proprietary license. See [`LICENSE.txt`](LICENSE.txt) for details.
