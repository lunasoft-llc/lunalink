# LunaLink Protocol Specification

| | |
|---|---|
| Protocol version | 1 |
| Document revision | 1.1 (2026-12-01): capability negotiation |
| Reference implementation | `LunaLink` .NET library 1.1.0 and later (capability negotiation requires 1.1.0) |
| Status | Describes the protocol as implemented. Sections marked *informative* are guidance, everything else is normative. |

The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are to be interpreted as described in RFC 2119.

## Contents

1. [Overview](#1-overview)
2. [Transport](#2-transport)
3. [Frame format](#3-frame-format)
4. [Payload encoding](#4-payload-encoding)
5. [Common data types](#5-common-data-types)
6. [Session lifecycle](#6-session-lifecycle)
7. [Messages](#7-messages)
8. [Reliable telemetry delivery](#8-reliable-telemetry-delivery)
9. [Remote writes](#9-remote-writes)
10. [Historian backfill](#10-historian-backfill)
11. [Security](#11-security)
12. [Limits and timeouts](#12-limits-and-timeouts)
13. [Error handling](#13-error-handling)
14. [Embedded implementations](#14-embedded-implementations-informative)
15. [Known gaps and proposals for version 2](#15-known-gaps-and-proposals-for-version-2-informative)
- [Appendix A: Test vectors](#appendix-a-test-vectors)

---

## 1. Overview

LunaLink moves real-time tag values from distributed **nodes** (edge devices, PLC gateways, field controllers) to a central **master** (SCADA server, historian), and carries write commands from the master back to nodes.

Design goals:

- **No silent data loss.** Telemetry is persisted on the node until the master confirms it was processed.
- **Ordered, duplicate-free delivery** per node, enforced by a durable sequence number.
- **Recovery from long outages** without replaying an unbounded backlog (full-state resync).
- **Compact framing** suitable for constrained links.

Roles:

| Role | Connects | Count |
|---|---|---|
| Master | Listens on a TCP port (default 7788) | One per deployment |
| Node | Connects to the master | Many |

A node is identified by its **NodeId**, a string that MUST stay stable for the lifetime of the node, including across restarts. Durable delivery state on both sides is keyed by NodeId.

## 2. Transport

- LunaLink runs over a single, long-lived TCP connection initiated by the node.
- The connection MAY be wrapped in TLS. When TLS is used, both sides MUST use **TLS 1.3**. The master MAY require a client certificate (mutual TLS).
- All multi-byte integers in the frame header and in encoded tag values are **big-endian** (network byte order).
- Either side MAY close the connection at any time. All delivery guarantees are provided by the application-level sequence and acknowledgement mechanism (section 8), not by TCP.

## 3. Frame format

Every message is carried in one frame:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+---------------------------------------------------------------+
|                      Magic = 0x4C4C4E4B ("LLNK")              |
+---------------+---------------+---------------+---------------+
|    Version    |  MessageType  |     Flags     |  Sequence ... |
+---------------+---------------+---------------+---------------+
|              ... Sequence (uint32)            | PayloadLen ...|
+---------------+---------------+---------------+---------------+
|            ... PayloadLen (uint32)            |  Payload ...  |
+---------------+---------------+---------------+---------------+
|                    Payload (PayloadLen bytes)                 |
+---------------------------------------------------------------+
|           CRC16 (uint16)      |
+-------------------------------+
```

| Offset | Size | Field | Description |
|---:|---:|---|---|
| 0 | 4 | Magic | `0x4C4C4E4B`. A frame with any other value is invalid. |
| 4 | 1 | Version | Protocol version. Senders MUST set `1`. |
| 5 | 1 | MessageType | See [7. Messages](#7-messages). |
| 6 | 1 | Flags | Bit field, see below. |
| 7 | 4 | Sequence | Transport sequence number, uint32. |
| 11 | 4 | PayloadLen | Length of the payload in bytes, uint32. MUST NOT exceed 4 194 304 (4 MiB). |
| 15 | PayloadLen | Payload | Encoded message, see [4. Payload encoding](#4-payload-encoding). |
| 15 + PayloadLen | 2 | CRC16 | Checksum over bytes `0 .. 15 + PayloadLen - 1` (header and payload). |

Total frame size is `17 + PayloadLen` bytes.

### 3.1 Flags

| Bit | Mask | Name | Meaning |
|---:|---|---|---|
| 0 | `0x01` | Compressed | Payload is LZ4-compressed (section 4.2). |
| 1 | `0x02` | RequiresAck | Receiver MUST answer with an `Ack` frame (section 7.14). |
| 2 | `0x04` | IsFragment | Reserved. Senders MUST NOT set this bit. |
| 3–7 | | | Reserved. Senders MUST set to 0. |

### 3.2 Transport sequence number

- Each side keeps its own counter per connection. The first frame sent on a connection carries `1`; each subsequent frame, including `Ack` frames, increments it by one. The counter wraps from `0xFFFFFFFF` to `0`.
- The transport sequence number only correlates `Ack` frames with `RequiresAck` frames. It is **not** used for ordering or deduplication of telemetry. That is the job of `NodeSequence` (section 8).

### 3.3 CRC16

CRC-16/CCITT-FALSE: polynomial `0x1021`, initial value `0xFFFF`, no input or output reflection, no final XOR. The check value for the ASCII string `123456789` is `0x29B1`.

```c
uint16_t lunalink_crc16(const uint8_t *data, size_t len) {
    uint16_t crc = 0xFFFF;
    for (size_t i = 0; i < len; i++) {
        crc ^= (uint16_t)data[i] << 8;
        for (int b = 0; b < 8; b++)
            crc = (crc & 0x8000) ? (uint16_t)((crc << 1) ^ 0x1021) : (uint16_t)(crc << 1);
    }
    return crc;
}
```

## 4. Payload encoding

### 4.1 MessagePack

Payloads are [MessagePack](https://github.com/msgpack/msgpack/blob/master/spec.md). Every message is encoded as a MessagePack **array**, where the array index is the field key listed in section 7. Maps MUST NOT be used.

- Encoders SHOULD use the smallest MessagePack representation for integers. Decoders MUST accept any valid integer encoding (`positive fixint`, `uint8`–`uint64`, `negative fixint`, `int8`–`int64`) for any integer field.
- Strings are UTF-8 (`fixstr`, `str8`, `str16`, `str32`).
- Byte fields are MessagePack `bin` (`bin8`, `bin16`, `bin32`).
- Optional fields are encoded as `nil` when absent.
- Booleans are `true` / `false`.
- Floating-point fields are `float32` or `float64` as listed.

**Forward compatibility.** New fields are only ever appended to the end of a message array. Therefore:

- A decoder MUST ignore array elements beyond the keys it knows.
- A decoder MUST treat missing trailing elements as their default value listed in section 7.

### 4.2 Compression

When the `Compressed` flag is set, the payload is an LZ4 block wrapped in the K4os `LZ4Pickler` container (version 0):

```
+--------+------------------+------------------------------+
| Header | Diff (0/1/2/4 B) | Data                         |
+--------+------------------+------------------------------+
```

- **Header** (1 byte): bits 0–2 are the container version and MUST be `0`. Bits 6–7 give the width of the Diff field: `00` = 0 bytes, `01` = 1 byte, `10` = 2 bytes, `11` = 4 bytes. Bits 3–5 are 0.
- **Diff** (little-endian unsigned): `uncompressed length - compressed length`.
- **Data**: if Diff is 0 (or its width is 0), Data is the uncompressed MessagePack payload as is. Otherwise Data is a raw LZ4 block (no LZ4 frame header) that decompresses to `len(Data) + Diff` bytes.

Sender rules (reference implementation):

- The sender compresses only when the uncompressed payload is at least **256 bytes** and the compressed container is strictly smaller. Payloads under 256 bytes are never compressed.
- Compression is optional for the sender. A sender MAY always send uncompressed payloads.
- A master MUST NOT send compressed frames to a node that negotiated `no-compression` (section 6.4).
- A receiver that did not negotiate `no-compression` MUST be able to decompress any payload with the `Compressed` flag.

## 5. Common data types

### 5.1 Timestamps

All timestamps are Unix time in **milliseconds**, UTC, as a signed 64-bit integer.

### 5.2 Tag identifiers (Guid)

Tags are identified by a 128-bit GUID carried as a 16-byte `bin` value in **.NET `Guid.ToByteArray()` order**: the first three groups are little-endian, the last eight bytes are as written.

```
Text form:  00112233-4455-6677-8899-aabbccddeeff
Wire bytes: 33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff
```

Implementations that use RFC 4122 byte order MUST swap bytes 0–3, 4–5 and 6–7 when converting.

### 5.3 DataType

| Value | Name | Value encoding (`ValueBytes`) |
|---:|---|---|
| 0 | Bool | 1 byte, `0x00` = false, any other value = true |
| 1 | Int16 | 2 bytes, big-endian two's complement |
| 2 | UInt16 | 2 bytes, big-endian |
| 3 | Int32 | 4 bytes, big-endian two's complement |
| 4 | UInt32 | 4 bytes, big-endian |
| 5 | Float32 | 4 bytes, IEEE 754 binary32, big-endian |
| 6 | Float64 | 8 bytes, IEEE 754 binary64, big-endian |
| 7 | String | UTF-8 bytes, no terminator |
| 8 | Enum | UTF-8 bytes of the enum's text value |
| 9 | Json | UTF-8 bytes of a JSON document |

- An **empty** `ValueBytes` (length 0) means the value is null, regardless of DataType.
- A receiver that sees an unknown DataType value SHOULD decode `ValueBytes` as UTF-8 text.

### 5.4 Quality

| Value | Name |
|---:|---|
| 1 | Good |
| 2 | Bad |
| 3 | Uncertain |
| 4 | NotConnected |

### 5.5 TagDeltaItem

A single tag value. Used in `TagDelta`, `SnapshotResp` and `HistoryBatch`.

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | TagId | bin(16) | empty | Tag GUID (section 5.2) |
| 1 | ValueBytes | bin | empty | Encoded value (section 5.3) |
| 2 | Quality | uint8 | 0 | Section 5.4 |
| 3 | TimestampMs | int64 | 0 | Source timestamp of the value |
| 4 | DataType | uint8 | 0 | Section 5.3 |
| 5 | TagName | str / nil | nil | Optional human-readable tag name |

## 6. Session lifecycle

```
Node                                              Master
 |  TCP connect (+ TLS 1.3 handshake)               |
 |------------------------------------------------->|
 |  Hello {NodeId, AuthToken, ...}                   |
 |------------------------------------------------->|  verify token
 |                       HelloAck {Accepted = true}  |
 |<-------------------------------------------------|
 |  TagDelta {NodeSequence = n}                      |
 |------------------------------------------------->|  process, persist n
 |              TagDeltaAck {Accepted, Expected n+1} |
 |<-------------------------------------------------|
 |  Heartbeat (every HeartbeatIntervalSeconds)       |
 |------------------------------------------------->|
 |                                    HeartbeatAck   |
 |<-------------------------------------------------|
 |                         TagWriteCmd {SeqRef, ...} |
 |<-------------------------------------------------|
 |  TagWriteAck {SeqRef, Status}                     |
 |------------------------------------------------->|
```

### 6.1 Handshake

1. The node opens the TCP connection and, if configured, completes the TLS 1.3 handshake.
2. The node MUST send `Hello` as its first frame.
3. The master validates `Hello`:
   - If the master has an auth token configured and `Hello.AuthToken` does not match it, the master sends `HelloAck` with `Accepted = false` and a `RejectReason`, then closes the connection.
   - If `NodeId` is empty or whitespace, the master rejects it the same way.
   - If `Capabilities` contains a malformed restriction (section 6.4), the master rejects it the same way.
   - Otherwise the master applies the negotiated capabilities, registers the node and sends `HelloAck` with `Accepted = true`.
4. The session is **established** once the node receives `HelloAck` with `Accepted = true`.

The master MUST complete the TLS handshake and receive a valid `Hello` within the handshake timeout (default 10 seconds), otherwise it closes the connection.

### 6.2 Messages allowed before the session is established

Before a successful `Hello`, the master only processes `Hello` and `Ping`. All other frames MUST be ignored. The node MUST NOT send any frame other than `Hello` or `Ping` before it receives an accepting `HelloAck`.

### 6.3 Duplicate NodeId

If a `Hello` arrives with a NodeId that is already registered on another connection, the master registers the new connection and closes the previous one ("newest wins"). This covers the common case where a node reconnects before the master has noticed that the old TCP connection is dead.

### 6.4 Capability negotiation

A node describes what it can **receive** in `Hello.Capabilities` (section 7.1). The master answers with the capabilities it will honour in `HelloAck.Capabilities` (section 7.2). Negotiation only restricts what the master sends to the node. It does not change what the node may send.

Tokens are compared case-insensitively. A master MUST ignore tokens it does not know, so informative tokens and tokens from newer nodes never break the handshake.

| Token | Sent by | Meaning |
|---|---|---|
| `caps-v1` | Master | The master understands and honours the tokens in this table. |
| `no-compression` | Node | The master MUST NOT set the `Compressed` flag on any frame to this node. |
| `max-payload=<n>` | Node | The master MUST NOT send a frame whose payload exceeds `n` bytes to this node. `n` is a decimal integer of at least 512. Values above 4 194 304 are treated as 4 194 304. If the token appears more than once, the smallest value applies. |

Rules:

1. A malformed `max-payload` token (not a plain decimal number, or below 512) MUST cause the master to reject the `Hello`. The rejection itself is sent uncompressed and fits in 512 bytes.
2. The master MUST apply the negotiated restrictions before it registers the node, so that no frame, including a broadcast, reaches the node in a form it cannot read.
3. In `HelloAck`, the master returns `caps-v1` followed by every restriction it applied, with `max-payload` carrying the effective value. Example: `["caps-v1", "no-compression", "max-payload=1024"]`.
4. A master that predates negotiation returns no `Capabilities` field, which decodes as an empty array. A node that requested restrictions and does not find `caps-v1` in `HelloAck` MUST assume the master may send compressed frames up to 4 MiB. It SHOULD close the connection if it cannot handle them.

How the master stays within `max-payload`:

| Message | Behaviour |
|---|---|
| `SnapshotResp` | Split into several `SnapshotResp` frames. Each is self-contained; the node applies them in turn. |
| Master → node `TagDelta` | Split into several `TagDelta` frames. |
| `TagWriteCmd` | Not sent. The master reports the write as `Failed` to its application. |
| Acks, `HelloAck`, `HeartbeatAck`, `Pong` | Always fit: their text fields are limited to 200 characters. |

A single tag value whose encoding cannot fit in the limit is omitted from `SnapshotResp` and broadcasts, and the master logs a warning.

### 6.5 After establishment (reference node behaviour, informative)

After `HelloAck`, the reference node:

1. Starts replaying its outbox (section 8).
2. Starts historian backfill if configured (section 10).
3. Sends `SnapshotReq` with `TagIds = nil`.
4. Sends `Subscribe` with the IDs of its local tags.
5. Sends `Heartbeat` every 5 seconds.

Only steps 1 and 5 are required for interoperability. A node MAY skip the others.

## 7. Messages

| Type | Name | Direction | Section |
|---|---|---|---|
| `0x01` | Hello | Node → Master | 7.1 |
| `0x02` | HelloAck | Master → Node | 7.2 |
| `0x03` | TagDelta | Node → Master, Master → Node | 7.3 |
| `0x04` | TagWriteCmd | Master → Node | 7.5 |
| `0x05` | TagWriteAck | Node → Master | 7.6 |
| `0x06` | Heartbeat | Node → Master | 7.7 |
| `0x07` | HeartbeatAck | Master → Node | 7.8 |
| `0x08` | SnapshotReq | Node → Master | 7.9 |
| `0x09` | SnapshotResp | Master → Node | 7.10 |
| `0x0A` | Subscribe | Node → Master | 7.11 |
| `0x0B` | Error | Reserved | 7.12 |
| `0x0C` | Ping | Node → Master | 7.13 |
| `0x0D` | Pong | Master → Node | 7.13 |
| `0x0E` | Ack | Either | 7.14 |
| `0x0F` | TagDeltaAck | Master → Node | 7.4 |
| `0x10` | HistoryBatch | Node → Master | 7.15 |
| `0x11` | HistoryBatchAck | Master → Node | 7.16 |

A receiver MUST ignore frames with an unknown MessageType.

### 7.1 Hello (`0x01`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | NodeId | str | `""` | Stable node identity. MUST NOT be empty. |
| 1 | NodeName | str | `""` | Human-readable name |
| 2 | Version | str | `""` | Node software version, informative |
| 3 | Capabilities | array of str | `[]` | Receive restrictions (`no-compression`, `max-payload=<n>`, section 6.4) and informative feature tokens. Reference node always sends `tag-delta`, `heartbeat`, `snapshot`, `write`, `history-sync-v1`. |
| 4 | TimestampMs | int64 | 0 | Node clock at send time |
| 5 | AuthToken | str / nil | nil | Shared secret, see section 11 |

### 7.2 HelloAck (`0x02`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | AssignedNodeId | str | `""` | NodeId the master registered (echo of `Hello.NodeId`) |
| 1 | ServerTimeMs | int64 | 0 | Master clock |
| 2 | HeartbeatIntervalSeconds | int32 | 5 | Interval at which the node SHOULD send `Heartbeat` |
| 3 | Accepted | bool | false | Whether the session is established |
| 4 | RejectReason | str / nil | nil | Set when `Accepted = false` |
| 5 | Capabilities | array of str | `[]` | Capabilities the master honours for this node, starting with `caps-v1` (section 6.4). Empty from masters without negotiation support. |

### 7.3 TagDelta (`0x03`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | Deltas | array of TagDeltaItem | `[]` | Tag values |
| 1 | BatchTimestampMs | int64 | 0 | Time the batch was created |
| 2 | NodeSequence | int64 | 0 | Durable per-node sequence, see section 8. MUST be ≥ 1 for Node → Master. |
| 3 | IsResyncBaseline | bool | false | Batch is a full-state baseline, see section 8.4 |

**Master → Node.** The master MAY send `TagDelta` to nodes that subscribed to tags (section 7.11). These frames carry `NodeSequence = 0`, are not acknowledged and are not part of the reliable delivery mechanism. The reference node implementation currently ignores them (see section 15).

### 7.4 TagDeltaAck (`0x0F`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | NodeSequence | int64 | 0 | Sequence of the acknowledged `TagDelta` |
| 1 | Accepted | bool | false | `true` if the batch was processed or is a duplicate |
| 2 | ExpectedSequence | int64 | 0 | Next sequence the master expects from this node |
| 3 | Duplicate | bool | false | `true` if the batch had already been processed |
| 4 | Error | str / nil | nil | Reason when `Accepted = false` |

### 7.5 TagWriteCmd (`0x04`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | SeqRef | uint32 | 0 | Correlates the `TagWriteAck` |
| 1 | TagId | bin(16) | empty | Target tag. All zero bytes when `QueryOnly`. |
| 2 | ValueBytes | bin | empty | Value to write (section 5.3) |
| 3 | DataType | uint8 | 0 | Section 5.3 |
| 4 | TagName | str / nil | nil | Optional |
| 5 | CommandId | str / nil | nil | Idempotency key. The reference master always sets it (32 lowercase hex characters). |
| 6 | ExpiresAtMs | int64 | 0 | The node MUST NOT execute the write after this time |
| 7 | QueryOnly | bool | false | Ask for the stored result of `CommandId` without writing |

### 7.6 TagWriteAck (`0x05`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | SeqRef | uint32 | 0 | `SeqRef` of the command |
| 1 | Success | bool | false | `true` only if `Status = Succeeded` |
| 2 | ErrorMessage | str / nil | nil | Status name when not successful |
| 3 | CommandId | str / nil | nil | `CommandId` of the command |
| 4 | Status | int32 | 0 | `0` Unknown, `1` Succeeded, `2` Failed, `3` Expired |

### 7.7 Heartbeat (`0x06`)

All fields are informative telemetry for the master's monitoring. A node MAY leave any of them at the default value.

| Key | Field | Type | Default |
|---:|---|---|---|
| 0 | TimestampMs | int64 | 0 |
| 1 | ConnectedDeviceCount | int32 | 0 |
| 2 | CpuPercent | float32 | 0 |
| 3 | AvailableMemoryBytes | int64 | 0 |
| 4 | PendingOutboxBatches | int64 | 0 |
| 5 | PendingOutboxTagValues | int64 | 0 |
| 6 | PendingOutboxBytes | int64 | 0 |
| 7 | OldestOutboxAgeSeconds | float64 | 0 |
| 8 | LastSuccessfulSyncMs | int64 / nil | nil |
| 9 | ConnectedAtMs | int64 | 0 |
| 10 | ReconnectCount | int64 | 0 |
| 11 | Devices | array of DeviceInventory | `[]` |
| 12 | Tags | array of TagInventory | `[]` |
| 13 | HistorySyncMode | str | `"parallel"` |
| 14 | HistorySyncActive | bool | false |
| 15 | HistorySyncedSamples | int64 | 0 |
| 16 | HistoryRemainingSamples | int64 | 0 |
| 17 | HistoryTotalSamples | int64 | 0 |
| 18 | HistorySyncPercent | float64 | 0 |
| 19 | HistorySyncError | str / nil | nil |

**DeviceInventory**: `[0] Id: str, [1] Name: str, [2] DriverId: str, [3] IsEnabled: bool, [4] HealthStatus: str, [5] LastSeenAtMs: int64`

**TagInventory**: `[0] Id: str, [1] Name: str, [2] Description: str, [3] Unit: str, [4] CurrentValue: str / nil, [5] Quality: uint8, [6] DataType: str, [7] TimestampMs: int64`

### 7.8 HeartbeatAck (`0x07`)

| Key | Field | Type | Default |
|---:|---|---|---|
| 0 | ServerTimeMs | int64 | 0 |

### 7.9 SnapshotReq (`0x08`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | TagIds | array of bin(16) / nil | nil | Tags to return. `nil` requests all tags. |

### 7.10 SnapshotResp (`0x09`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | Tags | array of TagDeltaItem | `[]` | Current values held by the master |
| 1 | ServerTimeMs | int64 | 0 | Master clock |

This response can be large and is usually compressed. The master MAY split one snapshot into several `SnapshotResp` frames, and does so whenever the snapshot would exceed the node's payload limit (section 6.4). A node MUST apply every `SnapshotResp` it receives. The reference node does not wait for a final frame, because each frame carries complete tag values.

### 7.11 Subscribe (`0x0A`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | TagIds | array of bin(16) | `[]` | Tags for which the node wants master → node `TagDelta` frames |

Each `Subscribe` replaces the node's previous subscription set. A node that never subscribes receives no master → node `TagDelta` frames.

### 7.12 Error (`0x0B`)

Reserved. Layout `[0] Code: int32, [1] Message: str`. The reference implementation does not send it. Receivers MUST NOT rely on it.

### 7.13 Ping (`0x0C`) and Pong (`0x0D`)

| Message | Key | Field | Type |
|---|---:|---|---|
| Ping | 0 | TimestampMs | int64 |
| Pong | 0 | EchoTimestampMs | int64 (copied from `Ping`) |
| Pong | 1 | ServerTimestampMs | int64 |

The master answers every `Ping` with `Pong`, also before the session is established. Round-trip time is `now - EchoTimestampMs`.

### 7.14 Ack (`0x0E`)

| Key | Field | Type | Description |
|---:|---|---|---|
| 0 | AckedSeq | uint32 | Transport sequence of the frame being acknowledged |

When a frame with the `RequiresAck` flag arrives, the receiver MUST send `Ack` with `AckedSeq` equal to that frame's transport sequence before processing the frame. `Ack` frames MUST NOT themselves set `RequiresAck`.

`Ack` only confirms that the frame was **received**, not that it was processed. The reference implementation does not set `RequiresAck` on any protocol message. Reliable telemetry uses `TagDeltaAck` instead.

### 7.15 HistoryBatch (`0x10`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | BatchId | str | `""` | Unique ID, correlates the ack |
| 1 | Samples | array of TagDeltaItem | `[]` | Historical samples |
| 2 | CursorTimestampMs | int64 | 0 | Position after this batch |
| 3 | CursorTagId | bin(16) | empty | Position after this batch |
| 4 | HasMore | bool | false | More samples remain |

### 7.16 HistoryBatchAck (`0x11`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | BatchId | str | `""` | `BatchId` of the batch |
| 1 | Accepted | bool | false | Batch was stored by the master |
| 2 | Error | str / nil | nil | Reason when rejected |

## 8. Reliable telemetry delivery

### 8.1 Node outbox

1. Before sending, the node MUST persist each batch of tag values in a durable outbox and assign it the next **NodeSequence**.
2. NodeSequence is a per-node, strictly increasing integer starting at 1. It MUST survive restarts, power loss and reconnections. It MUST NOT be reset while the NodeId stays the same (see section 8.6).
3. A batch MUST stay in the outbox until the master acknowledges it with `TagDeltaAck` where `Accepted = true`. A TCP-level success or a transport `Ack` is not enough.
4. The node MUST send batches in ascending NodeSequence order. The reference node uses stop-and-wait: it sends one batch and waits for its `TagDeltaAck` before sending the next. Pipelining is not recommended in version 1, because a rejected batch invalidates every batch sent after it.
5. If no `TagDeltaAck` arrives within the ACK timeout (reference default 5 s), the node keeps the batch and retries it with exponential backoff (reference: `min(2^attempts, 60)` seconds).

### 8.2 Master inbox

The master persists, per NodeId, the highest NodeSequence it has fully processed (`last`). For each incoming `TagDelta` with sequence `s`:

| Condition | Master action | TagDeltaAck |
|---|---|---|
| Session not established | Ignore (section 6.2) | None |
| `s ≤ 0` | Discard | `Accepted = false`, `ExpectedSequence = 1` |
| No `last` stored for this NodeId | Process, store `last = s` | `Accepted = true`, `ExpectedSequence = s + 1` |
| `s ≤ last` | Discard as duplicate | `Accepted = true`, `Duplicate = true`, `ExpectedSequence = last + 1` |
| `s = last + 1` | Process, store `last = s` | `Accepted = true`, `ExpectedSequence = s + 1` |
| `s > last + 1` and `IsResyncBaseline = false` | Record gap, discard | `Accepted = false`, `ExpectedSequence = last + 1`, `Error` set |
| `s > last + 1` and `IsResyncBaseline = true` | Process, store `last = s`, clear gap | `Accepted = true`, `ExpectedSequence = s + 1` |

"No `last` stored" happens on the first contact with a node, or after the master's inbox was reset. The first sequence received becomes the baseline.

### 8.3 Delivery semantics

The master stores `last` **after** handing the values to the application. A crash between the two leads to the batch being processed again after reconnection. Delivery to the master application is therefore **at least once**. Master applications SHOULD treat writes keyed by `(TagId, TimestampMs)` as idempotent.

### 8.4 Gap recovery and full-state resync

A gap means the master expects a sequence the node no longer holds (for example because outbox retention expired, or the master was restored from an older backup). The node recovers by sending a **resync baseline**:

1. Take a snapshot of the current value of every local tag.
2. Send it as `TagDelta` with `IsResyncBaseline = true` and `NodeSequence` equal to the **highest** sequence currently in the outbox.
3. When the master accepts it, delete every outbox batch with a sequence up to and including that value, then continue normal replay.

The node SHOULD trigger a resync when:

- it receives `Accepted = false` with `ExpectedSequence` lower than the sequence it sent, or
- its outbox backlog reaches a configured threshold (reference default: 1024 batches), to avoid replaying a long stale backlog. This collapse MUST NOT be used when the deployment requires every historical value (reference: `HistorySyncMode = Full`).

A resync baseline replaces history with current state. Intermediate values are lost by design. Use historian backfill (section 10) when they matter.

### 8.5 Outbox retention (informative)

The reference node limits the outbox by size (default 512 MiB) and age (default 7 days). Expired batches are moved to a quarantine table for operator review, not silently deleted.

### 8.6 Restarting the sequence is unsafe

If a node restarts with a lower NodeSequence than it used before, the master classifies the new batches as duplicates (`s ≤ last`) and answers `Accepted = true`. The node then deletes them. **The data is lost silently.** A node that cannot guarantee a persistent counter MUST follow the high-water-mark scheme in section 14.3.

## 9. Remote writes

1. The master sends `TagWriteCmd` with a new `SeqRef`, a unique `CommandId` and `ExpiresAtMs` (reference default: now + 30 s).
2. The node MUST make writes idempotent by `CommandId`:
   - If `CommandId` was seen before, the node MUST NOT execute the write again and MUST answer with the stored status.
   - If the command has expired on arrival, the node MUST NOT execute it, stores and answers `Expired`.
   - Otherwise the node stores `Unknown`, executes the write, then stores and answers `Succeeded` or `Failed`. If the outcome cannot be determined (for example the field device timed out), the status stays `Unknown`.
3. The stored state MUST survive restarts, so that a command retried after a reconnect is not executed twice.
4. `QueryOnly = true` asks for the stored status of `CommandId` without executing anything. If the node has no record, it answers `Unknown`.
5. The master waits up to 5 seconds for `TagWriteAck`. Without an answer it reports `Unknown` to its application, which MAY later use `QueryOnly` to learn the outcome.
6. If the command does not fit the node's negotiated payload limit (section 6.4), the master does not send it and reports `Failed`.

If `CommandId` is nil, the node executes the write without idempotency protection. The reference master never sends such commands.

## 10. Historian backfill

Historian backfill transfers locally stored history that the real-time path does not carry, for example values recorded while telemetry was collapsed into a resync baseline.

1. The node keeps a persistent **cursor** `(TimestampMs, TagId)` marking what the master has already stored. The initial cursor is `(0, all-zero Guid)`.
2. The node reads samples after the cursor in `(TimestampMs, TagId)` order, sends them as `HistoryBatch` with a fresh `BatchId` and the new cursor position, and waits for `HistoryBatchAck`.
3. Only after `Accepted = true` does the node persist the new cursor. On rejection, timeout or disconnect, the cursor stays where it was and the batch is sent again later.
4. The node stops when `HasMore = false`.

Batches SHOULD contain 100 to 10 000 samples. History batches are independent of NodeSequence and MAY be sent while outbox replay is running.

Reference node modes (`HistorySyncMode`), node-local configuration:

| Mode | Behaviour |
|---|---|
| `Parallel` (default) | Backfill runs alongside real-time replay, outbox collapse allowed |
| `Full` | Outbox collapse disabled, every batch is replayed |
| `Discard` | Cursor set to "now" on connect, no backfill |

## 11. Security

- **Transport security.** Without TLS, every frame, including `Hello.AuthToken`, travels in clear text. Deployments outside a physically protected network MUST enable TLS.
- **Authentication.** The master authenticates nodes by a shared `AuthToken` and, optionally, by client certificate. The master MUST compare tokens in constant time. The reference master compares SHA-256 digests with a constant-time comparison.
- **Node identity.** A shared token proves membership, not identity. Any holder of the token can register under any NodeId (section 6.3). Per-node credentials are planned (section 15).
- **Pre-authentication surface.** Before `Hello` succeeds, the master answers only `Ping` and closes connections that do not authenticate within the handshake timeout.
- **Server authentication.** Nodes SHOULD validate the master's certificate. Disabling validation is only acceptable for testing.

## 12. Limits and timeouts

| Item | Value | Configurable (reference) |
|---|---|---|
| Max payload size | 4 MiB (after compression) | Per node, down to 512 bytes, via `max-payload` (section 6.4) |
| Compression threshold | 256 bytes | Per node, off via `no-compression` (section 6.4) |
| Master handshake timeout (TLS + Hello) | 10 s | `HandshakeTimeoutSeconds` |
| Heartbeat interval | 5 s | Sent in `HelloAck` |
| Transport `Ack` timeout | 3 s | No |
| `TagDeltaAck` timeout (node) | 5 s | `AckTimeoutSeconds` |
| `HistoryBatchAck` timeout (node) | 2 × `AckTimeoutSeconds` | |
| `TagWriteAck` timeout (master) | 5 s | No |
| Write command expiry | 30 s | Per command |
| Retry backoff (node) | `min(2^attempts, 60)` s | `MaxRetryDelaySeconds` |
| Reconnect delay (node) | 5 s | `ReconnectDelaySeconds` |
| Outbox collapse threshold | 1024 batches | `OutboxReplayCollapseThreshold` |
| History batch size | 2000 (clamped to 100–10 000) | `HistoryBatchSize` |

## 13. Error handling

| Condition | Required behaviour |
|---|---|
| Magic mismatch | Close the connection. The stream cannot be resynchronised. |
| `PayloadLen` > 4 MiB | Close the connection. |
| CRC mismatch | Discard the frame and continue reading. The frame length has already been consumed, so the stream stays aligned. |
| Unknown `MessageType` | Ignore the frame. |
| Unknown `Version` | Reserved for future use. Version 1 receivers do not check it. Senders MUST send `1`. |
| Payload fails to decompress or decode | Ignore the message. The reference master logs the error and keeps the connection. |
| Frame received before the session is established | Ignore it (section 6.2). |

Because every reliable exchange is confirmed by an application-level ack, ignoring a frame never causes data loss: the sender times out and retries.

## 14. Embedded implementations (informative)

This section helps implement a LunaLink **node** on microcontrollers such as ESP32 or STM32.

### 14.1 Minimum feature set

| Feature | Required | Notes |
|---|---|---|
| TCP client, frame codec, CRC16 | Yes | |
| MessagePack encode and decode | Yes | Only arrays, no maps. Libraries such as `mpack` or `cmp` work well. |
| LZ4 block **decompression** | No, if `no-compression` is negotiated | Send `no-compression` in `Hello` and check for `caps-v1` in `HelloAck`. Against an older master the decoder (about 1 KB of code) is required. |
| `max-payload` | Recommended | Set it to the receive buffer size. The master then splits snapshots and broadcasts to fit. |
| LZ4 compression | No | Always sending uncompressed payloads is valid. |
| `Hello` / `HelloAck` | Yes | |
| `TagDelta` / `TagDeltaAck` with durable NodeSequence | Yes | See 14.3 |
| `Heartbeat` | Recommended | All fields MAY be default. Empty `Devices` and `Tags` arrays keep it small. |
| `TagWriteCmd` / `TagWriteAck` | If writes are supported | Without it the master reports `Unknown` after 5 s. |
| `SnapshotReq`, `Subscribe` | No | Skipping them also avoids the largest master responses. |
| `HistoryBatch` | No | |
| `Ack` | Yes, if peers may set `RequiresAck` | Trivial to implement |
| TLS 1.3 | Recommended | ESP-IDF 5.x and recent mbedTLS support it. |

### 14.2 Platform guidance

| Platform | Suitability |
|---|---|
| ESP32 family | Good. lwIP, mbedTLS with TLS 1.3, outbox in flash (LittleFS or a ring buffer in a dedicated partition). |
| STM32 F4 / F7 / H7 with Ethernet | Good. lwIP and mbedTLS, outbox in external flash or FRAM. |
| STM32 F0 / L0 | Only without TLS, with very small batches. |
| 8-bit AVR (ATmega) | Not suitable. There is not enough RAM for TCP, TLS, MessagePack and LZ4 together. Use a gateway. |

### 14.3 Durable sequence without wearing out flash

Writing NodeSequence to flash after every batch wears out flash quickly. Use a high-water mark:

1. Keep a persistent value `hwm` in flash (for example ESP32 NVS).
2. On boot, set `next = hwm` and immediately persist `hwm = next + K` (for example K = 1000).
3. Allocate sequences from `next` in RAM. When `next` reaches `hwm`, persist `hwm = next + K` before using it.
4. After a reboot, the sequence jumps ahead by up to K. The master sees a gap. Send the **first** batch after boot as a resync baseline (`IsResyncBaseline = true`, current value of every tag) so the master accepts the jump.

This costs one flash write every K batches and never reuses a sequence number. Values that were held in RAM at the time of the power loss are lost. Only a persistent outbox prevents that.

### 14.4 Memory sizing

- Choose a receive buffer size, then announce it with `max-payload=<n>` (frame size is `n + 17`). The master keeps every frame to this node within it.
- Without `SnapshotReq`, master → node frames are small (acks and write commands), typically under 512 bytes.
- `TagDeltaItem` with a 4-byte value and no name encodes to about 40 bytes. A 1 KB payload carries about 25 values.
- Keep batches small and send them stop-and-wait, as in section 8.1.

## 15. Known gaps and proposals for version 2 (informative)

| Topic | Current state | Proposal |
|---|---|---|
| Version check | Receivers ignore `Version` | Reject unsupported versions in `HelloAck` |
| Error message | `0x0B` defined but unused | Use it for protocol violations before closing |
| Node identity | Shared token, newest connection wins | Per-node tokens or certificates bound to NodeId |
| Master → node `TagDelta` | Master sends them, reference node ignores them | Define the handler or remove the broadcast |
| Liveness | Master relies on TCP to detect dead nodes | Close sessions that miss several heartbeats |
| Fragmentation | `IsFragment` reserved | Specify, or drop the flag |
| Compression container | Tied to K4os `LZ4Pickler` | Plain LZ4 block with an explicit uncompressed-length prefix |
| CRC16 | Redundant over TCP and TLS | Keep for links via serial or radio gateways, otherwise optional |

## Appendix A: Test vectors

All vectors were produced with the reference implementation.

### A.1 CRC16

`CRC16("123456789")` = `0x29B1`

### A.2 Guid

`00112233-4455-6677-8899-aabbccddeeff` → `33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff`

### A.3 Float32 value

`21.5` as Float32 → `41 ac 00 00`

### A.4 Ping frame

`Ping { TimestampMs = 1767225600000 }`, transport sequence 1:

```
4c 4c 4e 4b                       Magic "LLNK"
01                                Version 1
0c                                MessageType Ping
00                                Flags
00 00 00 01                       Sequence 1
00 00 00 0a                       PayloadLen 10
91 cf 00 00 01 9b 76 da a8 00     Payload: [1767225600000]
84 d2                             CRC16
```

### A.5 Hello payload

`Hello { NodeId = "node-1", NodeName = "Line 1", Version = "1.0.0", Capabilities = ["tag-delta"], TimestampMs = 1767225600000, AuthToken = "secret" }`

```
96                                array(6)
a6 6e 6f 64 65 2d 31              "node-1"
a6 4c 69 6e 65 20 31              "Line 1"
a5 31 2e 30 2e 30                 "1.0.0"
91 a9 74 61 67 2d 64 65 6c 74 61  ["tag-delta"]
cf 00 00 01 9b 76 da a8 00        1767225600000
a6 73 65 63 72 65 74              "secret"
```

### A.6 TagDelta payload

One Float32 value 21.5, quality Good, tag `00112233-4455-6677-8899-aabbccddeeff`, name `"T1"`, NodeSequence 42:

```
94                                array(4)
  91                              Deltas: array(1)
    96                            TagDeltaItem: array(6)
      c4 10 33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff   TagId
      c4 04 41 ac 00 00           ValueBytes (21.5)
      01                          Quality Good
      cf 00 00 01 9b 76 da a8 00  TimestampMs
      05                          DataType Float32
      a2 54 31                    TagName "T1"
  cf 00 00 01 9b 76 da a8 00      BatchTimestampMs
  2a                              NodeSequence 42
  c2                              IsResyncBaseline false
```

### A.7 Ack and TagWriteAck payloads

- `Ack { AckedSeq = 7 }` → `91 07`
- `TagWriteAck { SeqRef = 1, Success = true, ErrorMessage = nil, CommandId = "c1", Status = Succeeded }` → `95 01 c3 c0 a2 63 31 01`

### A.8 Compression container

| Input | Container length | First bytes | Meaning |
|---|---:|---|---|
| 300 zero bytes | 15 | `80 20 01 …` | Diff width 2, Diff = 0x0120 = 288, LZ4 block of 12 bytes |
| 70 000 zero bytes | 290 | `c0 53 10 01 00 …` | Diff width 4, Diff = 69 715, LZ4 block of 285 bytes |
| 300 random bytes | 301 | `00 …` | Diff width 0, data stored uncompressed |
| `TagDelta` with 20 items (787 bytes) | 59 | `80 db 02 …` | Diff = 731, LZ4 block of 56 bytes, sent with `Compressed` flag |
