# LunaLink Protocol Specification

| | |
|---|---|
| Protocol version | 1 |
| Document revision | 2.0 (2026-12-03): per-node credentials, liveness, `Goodbye`, `Error`, windowed delivery, portable compression, browse, events, arrays, failover. See the [changelog](../CHANGELOG.md). |
| Reference implementation | `LunaLink` .NET library 2.0.0 (capability negotiation requires 1.1.0, every 2.0 feature requires 2.0.0) |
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
15. [Known gaps](#15-known-gaps-informative)
16. [Capability token registry](#16-capability-token-registry)
17. [Versioning and deprecation policy](#17-versioning-and-deprecation-policy)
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
| Master | Listens on a TCP port (default 7788) | One per deployment, or two or more in a failover group (section 8.8) |
| Node | Connects to the master | Many |

In a failover group, a node is served by one master at a time.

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
| 4 | 1 | Version | Protocol version. Senders MUST set `1`. Receivers MUST check it (section 13). |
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
| 2–7 | | | Reserved. Senders MUST set to 0. Receivers MUST ignore them. |

Bit 2 was called `IsFragment` in revision 1.x and was never used. It is removed: large data is split at the message level (snapshots, history batches, browse responses), never at the frame level.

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

**`no-crc`.** On a TLS connection the record layer already authenticates every byte, so the CRC adds nothing. When both sides negotiated `no-crc` (section 6.4), each side MAY write `0x0000` in the CRC field of every frame after `HelloAck`, and the receiver MUST NOT validate it. The field stays in the frame, so the layout never changes. A master MUST NOT accept `no-crc` on a connection without TLS. `Hello` and `HelloAck` always carry a valid CRC, because negotiation is not finished when they are sent.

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

#### 4.2.1 Portable container (`lz4-block`)

The container above is specific to one .NET library. When both sides negotiated `lz4-block` (section 6.4), every compressed payload after `HelloAck`, in **both directions**, uses this container instead:

```
+------------------------------------+------------------------------+
| Uncompressed length (ULEB128)      | Raw LZ4 block                |
+------------------------------------+------------------------------+
```

- **Uncompressed length** is an unsigned LEB128 varint (7 bits per byte, least significant group first, high bit set on every byte except the last). It MUST be between 1 and 4 194 304.
- **Raw LZ4 block** is a standard LZ4 block as produced by `LZ4_compress_default` and read by `LZ4_decompress_safe` of the reference LZ4 library, with no frame header.
- A receiver MUST treat a payload whose block does not decompress to exactly the announced length as undecodable (section 13).

`Hello` and `HelloAck` are never compressed, because negotiation is not finished when they are sent. Senders apply the same 256 byte threshold and "strictly smaller" rule as above.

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

| 10 | Int64Array | MessagePack array of integers (needs `arrays-v1`) |
| 11 | Float64Array | MessagePack array of `float64` (needs `arrays-v1`) |
| 12 | StringArray | MessagePack array of `str` (needs `arrays-v1`) |
| 13 | Blob | Raw bytes (needs `arrays-v1`) |

- An **empty** `ValueBytes` (length 0) means the value is null, regardless of DataType.
- Types 10 to 13 need `arrays-v1` (section 6.4). A node MUST NOT send them to a master that did not return `arrays-v1`: the master would decode them as text. The reference node drops such values from a batch with a warning when the master lacks `arrays-v1`. An encoded array or blob value MUST NOT exceed 1 MiB (`MaxArrayValueBytes`) and MUST fit the peer's payload limit. There are no user-defined structures: use `Json` for those.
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

### 5.6 EventItem

A discrete event (alarm raised, door opened, batch finished). Carried in `TagDelta` key 4, so events travel in the same durable, sequenced path as values (section 8.7).

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | EventId | bin(16) | empty | Unique event GUID (section 5.2). The master deduplicates by it. |
| 1 | SourceTagId | bin(16) / nil | nil | Tag the event belongs to, if any |
| 2 | Severity | uint16 | 0 | 1 (lowest) to 1000 (highest), as in OPC UA |
| 3 | Message | str | `""` | Human-readable text |
| 4 | TimestampMs | int64 | 0 | Source time of the event |
| 5 | Category | str / nil | nil | Free classification, for example `alarm`, `audit`, `process` |
| 6 | RequiresAck | bool | false | An operator is expected to acknowledge it with `EventAck` (section 7.20) |
| 7 | Active | bool | true | `false` reports that a condition returned to normal |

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
3. The master validates `Hello` in this order. At the first failure it sends `HelloAck` with `Accepted = false` and a `RejectReason`, then closes the connection:
   1. The frame `Version` is supported: `unsupported-version`. This rejection also lists `SupportedVersions` (section 7.2).
   2. `NodeId` is not empty or whitespace: `node-id-required`.
   3. The credentials are valid for the authentication mode (section 11.1): `invalid-credentials`, `unknown-node`, `node-disabled` or `certificate-mismatch`.
   4. `Capabilities` contains no malformed token (section 6.4): `invalid-capability`.
   5. In a failover pair, no other master holds the lease for this NodeId: `leased-by-other-master` (section 8.8).

   Otherwise the master applies the negotiated capabilities, registers the node and sends `HelloAck` with `Accepted = true`.
4. The session is **established** once the node receives `HelloAck` with `Accepted = true`.

`RejectReason` starts with one of the codes above, optionally followed by `: ` and text for humans. Nodes SHOULD act on the code only. A node that gets `leased-by-other-master` SHOULD try its next master endpoint.

The master MUST complete the TLS handshake and receive a valid `Hello` within the handshake timeout (default 10 seconds), otherwise it closes the connection.

### 6.2 Messages allowed before the session is established

Before a successful `Hello`, the master only processes `Hello` and `Ping`. For any other frame it MUST NOT process the frame, SHOULD send `Error` with code `3` (`not-authenticated`) and MUST close the connection. The node MUST NOT send any frame other than `Hello` or `Ping` before it receives an accepting `HelloAck`.

### 6.3 Duplicate NodeId

If a `Hello` arrives with a NodeId that is already registered on another connection, the master registers the new connection and closes the previous one ("newest wins"). This covers the common case where a node reconnects before the master has noticed that the old TCP connection is dead. The previous session ends with reason `Replaced` (section 6.6).

Newest wins applies only when the new connection proved the same identity. With per-node credentials or certificates (section 11.1) a valid `Hello` is that proof. In `Shared` mode any token holder can take over a NodeId, which is why `Shared` is a legacy mode.

### 6.4 Capability negotiation

A node describes what it can **receive** in `Hello.Capabilities` (section 7.1). The master answers with the capabilities it will honour in `HelloAck.Capabilities` (section 7.2). Negotiation only restricts what the master sends to the node. It does not change what the node may send.

Tokens are compared case-insensitively. A master MUST ignore tokens it does not know, so informative tokens and tokens from newer nodes never break the handshake.

| Token | Sent by | Meaning |
|---|---|---|
| `caps-v1` | Master | The master understands and honours the tokens in this table. |
| `no-compression` | Node | The master MUST NOT set the `Compressed` flag on any frame to this node. |
| `max-payload=<n>` | Node | The master MUST NOT send a frame whose payload exceeds `n` bytes to this node. `n` is a decimal integer of at least 512. Values above 4 194 304 are treated as 4 194 304. If the token appears more than once, the smallest value applies. |
| `goodbye` | Both | The node may send `Goodbye` before a planned close (section 6.6). |
| `window=<n>` | Both | Windowed delivery (section 8.1). The node offers up to `n` (decimal, 1 to 256) unacknowledged `TagDelta` batches in flight. The master answers with the window it grants, at most the offer. |
| `lz4-block` | Both | Compressed payloads in both directions use the portable container (section 4.2.1). |
| `no-crc` | Both | The CRC field is not computed or checked (section 3.3). TLS connections only. |
| `master-delta` | Node | The node applies master → node `TagDelta` frames (section 7.3). |
| `browse-v1` | Both | The node answers `BrowseReq` (sections 7.18 and 7.19). |
| `events-v1` | Both | `TagDelta` may carry `Events`, and the master may send `EventAck` (section 8.7). |
| `arrays-v1` | Both | Data types 10 to 13 are allowed (section 5.3). |

For tokens marked "Both", the node offers the feature in `Hello` and the master returns the same token in `HelloAck` when it agrees. A feature is active only when it appears in both. A master MUST NOT return a token the node did not offer, except `caps-v1`. Section 16 lists every token, including informative ones.

Rules:

1. A malformed `max-payload` or `window` token (not a plain decimal number, or out of range) MUST cause the master to reject the `Hello` with `invalid-capability`. The rejection itself is sent uncompressed and fits in 512 bytes.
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

### 6.6 Liveness and session end

The master tracks the time of the last frame received on each established session.

1. If no frame arrives for `HeartbeatIntervalSeconds × HeartbeatMissLimit` (reference: 5 s × 3 = 15 s), the master SHOULD send `Error` with code `7` (`heartbeat-timeout`) and MUST close the session. A node with nothing else to send therefore MUST send `Heartbeat` at the interval given in `HelloAck`.
2. Both sides SHOULD enable TCP keepalive as a second safety net.
3. Before closing a session on purpose (service stop, reconfiguration, firmware update), a node that negotiated `goodbye` SHOULD send `Goodbye` (section 7.17) and then close. The master closes the session as soon as it receives `Goodbye`.

Every session end has exactly one reason, which the master reports to its application (reference: `OnNodeDisconnectedAsync`):

| Reason | Cause |
|---|---|
| `Goodbye` | The node sent `Goodbye` |
| `HeartbeatTimeout` | Rule 1 |
| `Replaced` | A newer connection registered the same NodeId (section 6.3) |
| `ProtocolError` | The master closed the session because of a protocol violation (section 13) |
| `ConnectionLost` | The TCP or TLS connection ended without `Goodbye` |
| `ServerStopping` | The master is shutting down |

The master keeps the last known state of every node it has seen since it started: `Online` while a session is established, otherwise `Offline`, with the time of the last frame received (`LastSeen`).

### 6.7 Pre-authentication limits

So that unauthenticated peers cannot exhaust the master, the reference master applies these limits until `Hello` succeeds. All of them are configurable.

| Limit | Reference default | When exceeded |
|---|---|---|
| Unauthenticated connections per remote IP | 32 | The **oldest** unauthenticated connection from that IP is closed, so a valid node can always get in |
| Unauthenticated connections in total | 512 | The oldest unauthenticated connection overall is closed |
| Failed `Hello` attempts per remote IP | 5 within 60 s | The IP is locked out for 2 s, doubling on each further failure up to 300 s. A connection from a locked-out IP gets `Error` code `6` (`rate-limited`) and is closed. On a TLS listener the lockout is applied before the TLS handshake, so the connection is closed without `Error`. |

A connection counts as unauthenticated from the moment it is accepted, including while its TLS handshake runs. Until `Hello` succeeds the reference master also limits frames to 64 KiB, and a compressed payload may not expand beyond that. A frame that cannot be decoded before the session is established closes the connection with `Error` 5 and counts as a failed `Hello`. Limits per address apply to the IPv4 address, or to the /64 prefix of an IPv6 address.

Every rejection is logged with its reason and remote address.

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
| `0x0B` | Error | Either | 7.12 |
| `0x0C` | Ping | Node → Master | 7.13 |
| `0x0D` | Pong | Master → Node | 7.13 |
| `0x0E` | Ack | Either | 7.14 |
| `0x0F` | TagDeltaAck | Master → Node | 7.4 |
| `0x10` | HistoryBatch | Node → Master | 7.15 |
| `0x11` | HistoryBatchAck | Master → Node | 7.16 |
| `0x12` | Goodbye | Node → Master | 7.17 |
| `0x13` | BrowseReq | Master → Node | 7.18 |
| `0x14` | BrowseResp | Node → Master | 7.19 |
| `0x15` | EventAck | Master → Node | 7.20 |

A receiver MUST ignore frames with an unknown MessageType.

### 7.1 Hello (`0x01`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | NodeId | str | `""` | Stable node identity: 1 to 128 characters, no control characters. Otherwise the master rejects with `node-id-required`. |
| 1 | NodeName | str | `""` | Human-readable name |
| 2 | Version | str | `""` | Node software version, informative |
| 3 | Capabilities | array of str | `[]` | Receive restrictions (`no-compression`, `max-payload=<n>`, section 6.4) and informative feature tokens. Reference node always sends `tag-delta`, `heartbeat`, `snapshot`, `write`, `history-sync-v1`. |
| 4 | TimestampMs | int64 | 0 | Node clock at send time |
| 5 | AuthToken | str / nil | nil | Shared or per-node secret, see section 11.1 |

### 7.2 HelloAck (`0x02`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | AssignedNodeId | str | `""` | NodeId the master registered (echo of `Hello.NodeId`) |
| 1 | ServerTimeMs | int64 | 0 | Master clock |
| 2 | HeartbeatIntervalSeconds | int32 | 5 | Interval at which the node SHOULD send `Heartbeat` |
| 3 | Accepted | bool | false | Whether the session is established |
| 4 | RejectReason | str / nil | nil | Set when `Accepted = false` |
| 5 | Capabilities | array of str | `[]` | Capabilities the master honours for this node, starting with `caps-v1` (section 6.4). Empty from masters without negotiation support. |
| 6 | SupportedVersions | bin | empty | Frame versions the master accepts, one byte each (for example `c4 01 01` for `[1]`). Always set by a 2.0 master; required when `RejectReason` is `unsupported-version`. Decoders SHOULD also accept an array of integers. |

### 7.3 TagDelta (`0x03`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | Deltas | array of TagDeltaItem | `[]` | Tag values |
| 1 | BatchTimestampMs | int64 | 0 | Time the batch was created |
| 2 | NodeSequence | int64 | 0 | Durable per-node sequence, see section 8. MUST be ≥ 1 for Node → Master. |
| 3 | IsResyncBaseline | bool | false | Batch is a full-state baseline, see section 8.4 |
| 4 | Events | array of EventItem / nil | nil | Events in this batch (section 5.6). Only with `events-v1`. A batch MAY carry events and no values. |

**Master → Node.** A master → node `TagDelta` carries the current values of tags the node subscribed to (section 7.11) that the master received from **other** nodes, for example an interlock value that one PLC gateway needs from another. These frames carry `NodeSequence = 0`, are not acknowledged and are not part of the reliable delivery mechanism: a node that misses one gets the current values with its next `SnapshotReq`. The master MUST NOT echo a node's own values back to it. A node that offered `master-delta` MUST apply the values like `SnapshotResp` values; a node that did not offer it MAY ignore the frames.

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

All fields are informative telemetry for the master's monitoring. A node MAY leave any of them at the default value, except `TimestampMs`, which a node with a real-time clock SHOULD set to its current time.

**Clock skew.** The master compares `TimestampMs` with its own clock when the heartbeat arrives. If the difference exceeds a threshold (reference: 5 s, `ClockSkewThresholdSeconds`), the master reports it (reference: `OnClockSkewAsync`) and MAY mark the values of that node with quality `Uncertain` until the skew is gone (reference: `MarkClockSkewedValuesUncertain`). A `TimestampMs` of 0 means the node has no clock and is not checked. Masters older than 2.0 ignore the comparison, so no new field is needed.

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

**TagInventory**: `[0] Id: str, [1] Name: str, [2] Description: str, [3] Unit: str, [4] CurrentValue: str / nil, [5] Quality: uint8, [6] DataType: str, [7] TimestampMs: int64, [8] Path: str / nil, [9] RangeLow: float64 / nil, [10] RangeHigh: float64 / nil, [11] Writable: bool, [12] Deadband: float64 / nil`

Keys 8 to 12 are tag metadata (2.0): `Path` is hierarchical with `/` separators (`Site/Area/Device/Tag`), `RangeLow` and `RangeHigh` are the engineering range, `Writable` says whether the master may send `TagWriteCmd` for this tag, `Deadband` is the absolute change below which the node does not report a new value. `Id` is the tag GUID in text form when the tag is a LunaLink tag.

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

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | Code | int32 | 0 | See the table below |
| 1 | Message | str | `""` | Text for logs, at most 200 characters |

A side sends `Error` just before it closes the connection because of a protocol violation, so the peer can log a reason instead of a bare disconnect. A receiver MUST NOT expect a reply and SHOULD log it. `Error` never replaces an application-level ack: a rejected `TagDelta` is still answered with `TagDeltaAck`.

| Code | Name | Sent when |
|---:|---|---|
| 1 | `bad-magic` | A frame header does not start with the magic |
| 2 | `frame-too-large` | `PayloadLen` exceeds the receiver's limit |
| 3 | `not-authenticated` | A frame other than `Hello` or `Ping` arrived before the session was established |
| 4 | `unsupported-version` | The frame `Version` is not supported |
| 5 | `decode-failed` | A payload could not be decompressed or decoded |
| 6 | `rate-limited` | Pre-authentication limits (section 6.7) |
| 7 | `heartbeat-timeout` | No frame within the liveness limit (section 6.6) |
| 8 | `shutting-down` | The master is stopping |
| 9 | `unauthorized-tag` | The node published a tag it does not own and the master is in `Reject` mode (section 11.2) |

Receivers MUST accept unknown codes.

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

### 7.17 Goodbye (`0x12`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | Reason | str / nil | nil | Why the node is closing, at most 200 characters, for example `service-stop` |

Sent by a node that negotiated `goodbye`, immediately before a planned close. Not acknowledged. Batches still in the outbox stay there and are sent after the next connection.

### 7.18 BrowseReq (`0x13`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | RequestId | str | `""` | Correlates the responses |
| 1 | Offset | int32 | 0 | Index of the first tag to return |
| 2 | MaxItems | int32 | 0 | Most tags per response; 0 lets the node choose |
| 3 | PathPrefix | str / nil | nil | Only tags whose `Path` starts with it |

Sent by the master only to nodes that negotiated `browse-v1`.

### 7.19 BrowseResp (`0x14`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | RequestId | str | `""` | From `BrowseReq` |
| 1 | Tags | array of TagInventory | `[]` | Tag metadata, see section 7.7 |
| 2 | HasMore | bool | false | More tags follow after `NextOffset` |
| 3 | NextOffset | int32 | 0 | `Offset` for the next `BrowseReq` |
| 4 | Error | str / nil | nil | Set if the node could not browse |

A node answers every `BrowseReq` with one `BrowseResp`. It MUST keep each response within 4 MiB; a node with a small transmit buffer returns fewer tags and sets `HasMore`. The master pages through the tag list by repeating `BrowseReq` with `NextOffset` until `HasMore = false`.

### 7.20 EventAck (`0x15`)

| Key | Field | Type | Default | Description |
|---:|---|---|---|---|
| 0 | EventId | bin(16) | empty | Event being acknowledged |
| 1 | AckedBy | str / nil | nil | Operator or system that acknowledged |
| 2 | AckedAtMs | int64 | 0 | Time of the acknowledgement |
| 3 | Comment | str / nil | nil | Optional text |

Sent by the master to nodes that negotiated `events-v1`. Not acknowledged at the transport level; the master repeats it after a reconnect if its application still considers the event unacknowledged.

## 8. Reliable telemetry delivery

### 8.1 Node outbox

1. Before sending, the node MUST persist each batch of tag values in a durable outbox and assign it the next **NodeSequence**.
2. NodeSequence is a per-node, strictly increasing integer starting at 1. It MUST survive restarts, power loss and reconnections. It MUST NOT be reset while the NodeId stays the same (see section 8.6).
3. A batch MUST stay in the outbox until the master acknowledges it with `TagDeltaAck` where `Accepted = true`. A TCP-level success or a transport `Ack` is not enough.
4. The node MUST send batches in ascending NodeSequence order. Without `window` (section 6.4) the node uses stop-and-wait: it sends one batch and waits for its `TagDeltaAck` before sending the next.
   With a granted window `w`, the node MAY have up to `w` batches sent and not yet acknowledged. The master processes and acknowledges them strictly in order, as before. If any `TagDeltaAck` in the window has `Accepted = false`, the node MUST discard every later ack of that window, go back to `ExpectedSequence` and send again from there (go-back-N); batches the master already processed are recognised as duplicates. The window never weakens ordering or duplicate detection: they are enforced by the master per batch.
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

If processing fails (the application or the inbox store throws), nothing is stored and the master answers `Accepted = false`, `ExpectedSequence = s`, `Error = "processing-failed"`. The node keeps the batch and sends it again after its retry delay.

"No `last` stored" happens on the first contact with a node, or after the master's inbox was reset. The first sequence received becomes the baseline.

### 8.3 Delivery semantics

The master supports two modes, chosen by the master application. Nothing changes on the wire.

| Mode | How | Delivery to the application |
|---|---|---|
| Default | The master stores `last` in its own inbox **after** handing the values to the application. A crash between the two leads to the batch being processed again after reconnection. | At least once. Applications SHOULD treat writes keyed by `(TagId, TimestampMs)` as idempotent. |
| Transactional | The application stores the values and `last` **in the same transaction** of its own database (reference: an `ILunaLinkInboxStore` that also implements `ILunaLinkTransactionalInbox`). | Exactly once. Either both are stored or neither is, so a retried batch is always recognised as a duplicate. |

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

### 8.7 Events

Events (section 5.6) are written to the node outbox together with, or instead of, tag values and are sent in `TagDelta` key 4. They therefore inherit every delivery rule of this section: durable on the node, ordered, never deleted before `TagDeltaAck`, and processed once per `NodeSequence` by the master.

1. A node MUST NOT put events in a batch for a master that did not return `events-v1`, because an older master ignores unknown fields and would acknowledge the batch. The reference node keeps such events in a separate durable queue and moves them into the outbox once a master with `events-v1` accepts the session.
2. The master additionally deduplicates by `EventId`, so an event that reaches it twice (for example in a resync baseline) is reported to the application once.
3. A resync baseline (section 8.4) MUST carry every event still in the batches it replaces: unlike values, events cannot be rebuilt from current state.
4. When an operator acknowledges an event with `RequiresAck = true`, the master sends `EventAck`. The node reports it to its application (reference: `OnEventAcknowledgedAsync`).

### 8.8 Master failover

A deployment MAY run two or more masters that share their inbox state.

1. The node has an ordered list of master endpoints. It connects to the first. If the connection fails or the master rejects it with `leased-by-other-master`, it tries the next one, and wraps around after the last.
2. The masters share `last` per NodeId through a shared inbox store (reference: `ILunaLinkInboxStore` backed by one database).
3. Only one master may serve a NodeId at a time. A master takes a **lease** on the NodeId in the shared store when it accepts `Hello`, renews it with every heartbeat and releases it when the session ends. A lease that is not renewed expires after `LeaseSeconds` (reference: 15 s). A master MUST reject a `Hello` with `leased-by-other-master` while another master holds a valid lease.
4. Because the inbox is shared, the standby master continues exactly where the failed master stopped: batches the failed master processed are duplicates, the others are processed once.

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
- **Pre-authentication surface.** Before `Hello` succeeds, the master answers only `Ping`, closes connections that do not authenticate within the handshake timeout and applies the limits of section 6.7.
- **Server authentication.** Nodes SHOULD validate the master's certificate, by CA or by pinning its public key. Disabling validation is only acceptable for testing.

### 11.1 Authentication modes

| Mode | Proof | Identity | Use |
|---|---|---|---|
| `Shared` | `AuthToken` equals the master's shared token | Membership only: any token holder can register as any NodeId | Legacy, single trusted site |
| `PerNode` | `AuthToken` matches a token registered for **this** NodeId | NodeId | Default for new installations |
| `Certificate` | mutual TLS, and the client certificate is bound to the NodeId | NodeId | Highest assurance; no token on the wire |

Rules:

1. The master keeps a **node registry**. Each entry holds the NodeId, the SHA-256 digests of up to two active tokens (never the tokens themselves), an optional certificate thumbprint, an enabled flag and the node's tag permissions (section 11.2).
2. Tokens MUST be compared in constant time. The reference master compares SHA-256 digests with a constant-time comparison.
3. Two active tokens per node allow rotation without downtime: register the new token, reconfigure the node, then remove the old token. Both are valid in between.
4. In `Certificate` mode, the client certificate MUST chain to a trusted CA and its subject CN, or a SAN URI of the form `urn:lunalink:node:<NodeId>`, MUST equal `Hello.NodeId`. If the registry entry has a thumbprint, it MUST match as well. The trusted CA is configured explicitly (the reference master refuses to start in `Certificate` mode without one), and the certificate MUST carry the client authentication extended key usage (`1.3.6.1.5.5.7.3.2`). In `PerNode` mode a registered thumbprint is mandatory: a node whose entry has a thumbprint MUST present that certificate, the token alone is not enough.
5. A disabled entry is rejected with `node-disabled`, an unknown NodeId with `unknown-node`, a wrong token with `invalid-credentials`, a certificate that is not bound to the NodeId with `certificate-mismatch`. Failed attempts count towards the lockout in section 6.7. A master SHOULD send `unknown-node` and `node-disabled` to the node as `invalid-credentials`, so that an unauthenticated peer cannot find out which NodeIds exist, and keep the precise code in its own log. The reference master does so unless `DetailedRejectReasons` is set.

### 11.2 Authorization

The registry entry also states which tags a node may publish and which of them the master may write:

- `OwnedTags`: tag GUIDs, or tag path prefixes ending in `/` or `*`. Empty means the node may publish any tag.
- `WritableTags`: the same syntax. Empty means no tag of this node is writable.
- `ReadableTags`: tags of other nodes this node may subscribe to (`Subscribe`, section 7.11): GUIDs, `node:<NodeId>` for every tag bound to that node, or `*`. A node may always subscribe to its own tags. Subscriptions to other tags are ignored. A master without a registry entry for the node applies no read restriction.

A GUID pattern authorizes exactly that TagId. A name pattern authorizes the tag name only, so the master binds the TagId to the node: the first node that publishes a TagId under one of its own names owns it, and a TagId that is bound to another node, or listed as a GUID in another node's `OwnedTags`, is unauthorized even when the name matches. The reference master stores these bindings in its inbox so they survive a restart. A write matched by a name pattern is refused when its TagId is bound to another node. The `SourceTagId` of an event (section 8.7) is checked like a value.

The master checks every value in `TagDelta` and `HistoryBatch` against `OwnedTags`. In `Reject` mode it drops the whole batch, sends `TagDeltaAck` with `Accepted = false` and `Error = "unauthorized-tag"`, and closes the session with `Error` code 9. In `Log` mode it drops only the unauthorized values and processes the rest. `Off` disables the check. Every violation is reported to the application (reference: `OnUnauthorizedTagAsync`).

The master refuses a write to a tag that is not in `WritableTags` with status `Failed`, without sending anything to the node. A `TagWriteAck` is accepted only from the node the command was sent to and, when it carries a `CommandId`, only with the command's `CommandId`.

## 12. Limits and timeouts

| Item | Value | Configurable (reference) |
|---|---|---|
| Max payload size | 4 MiB (after compression) | Per node, down to 512 bytes, via `max-payload` (section 6.4) |
| Compression threshold | 256 bytes | Per node, off via `no-compression` (section 6.4) |
| Master handshake timeout (TLS + Hello) | 10 s | `HandshakeTimeoutSeconds` |
| Heartbeat interval | 5 s | `HeartbeatIntervalSeconds`, sent in `HelloAck` |
| Liveness limit (master) | 3 missed heartbeats | `HeartbeatMissLimit` |
| Clock skew threshold (master) | 5 s | `ClockSkewThresholdSeconds` |
| Delivery window | 1 (stop-and-wait); reference node offers 16, master grants up to 64 | `DeliveryWindow`, `MaxDeliveryWindow` |
| Failover lease | 15 s | `LeaseSeconds` |
| Unauthenticated connections | 32 per IP, 512 in total | `MaxUnauthenticatedConnectionsPerIp`, `MaxUnauthenticatedConnections` |
| Failed Hello lockout | 5 failures in 60 s, then 2 s doubling to 300 s | `FailedHelloLimit`, `FailedHelloWindowSeconds` |
| Array or blob value | 1 MiB | `MaxArrayValueBytes` |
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
| Magic mismatch | Send `Error` 1, close the connection. The stream cannot be resynchronised. |
| `PayloadLen` above the receiver's limit | Send `Error` 2, close the connection. |
| CRC mismatch | Discard the frame and continue reading. The frame length has already been consumed, so the stream stays aligned. Not checked with `no-crc`. |
| Unknown `MessageType` | Ignore the frame. |
| Unsupported `Version` in `Hello` | Reject with `HelloAck { Accepted = false, RejectReason = "unsupported-version", SupportedVersions = [1] }` and close. |
| Unsupported `Version` in any other frame | Send `Error` 4, close the connection. |
| Payload fails to decompress or decode | After the session is established: ignore the message; the reference master logs the error and keeps the connection. Before it: send `Error` 5 and close; the master counts it as a failed `Hello` (section 6.7). |
| Compressed payload that would expand beyond the receiver's limit | Treat as a decode failure without decompressing. Before the session is established the reference master accepts at most 64 KiB, compressed or not. |
| Frame received before the session is established | Send `Error` 3, close the connection (section 6.2). |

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
- **TLS cost.** On ESP32 with ESP-IDF 5.4 (mbedTLS), TLS 1.3 with server verification and a client certificate added about 126 KiB to the application image (115 KB code, 13 KB read-only data) and about 1 KB of static RAM (lunalink-esp32 0.2.0 demo, measured with `idf.py size`). Heap use during the handshake and the session is separate and dominated by the mbedTLS record buffers (two buffers of 16 KiB with the default configuration, which can be reduced). A node without TLS saves this flash and RAM, but then must not use `no-crc`, and its tokens and values travel in clear text.
- For comparison, on the same node `lz4-block` decompression costs about 1.7 KB of code, and a flash-backed outbox (LittleFS and a segmented log) about 62 KiB of flash and 1.4 KB of static RAM.

## 15. Known gaps (informative)

Every gap listed in revision 1.1 is closed in revision 2.0. New proposals are collected as issues with the "Protocol proposal" template in the reference implementation's repository, and are added here once accepted.

## 16. Capability token registry

Every token used in `Hello.Capabilities` or `HelloAck.Capabilities`. Third parties that need a private token MUST prefix it with `x-<vendor>-` (for example `x-acme-fastpath`), so it can never collide with a future standard token. New standard tokens are added only through a revision of this document.

| Token | Kind | Since | Section |
|---|---|---|---|
| `caps-v1` | Master marker | 1.1 | 6.4 |
| `no-compression` | Restriction | 1.1 | 6.4 |
| `max-payload=<n>` | Restriction | 1.1 | 6.4 |
| `goodbye` | Feature | 2.0 | 6.6 |
| `window=<n>` | Feature | 2.0 | 8.1 |
| `lz4-block` | Feature | 2.0 | 4.2.1 |
| `no-crc` | Feature | 2.0 | 3.3 |
| `master-delta` | Feature | 2.0 | 7.3 |
| `browse-v1` | Feature | 2.0 | 7.18 |
| `events-v1` | Feature | 2.0 | 8.7 |
| `arrays-v1` | Feature | 2.0 | 5.3 |
| `tag-delta`, `heartbeat`, `snapshot`, `write`, `history-sync-v1` | Informative | 1.0 | 7.1 |

## 17. Versioning and deprecation policy

- **Document revisions** follow `MAJOR.MINOR`. A minor revision only adds optional, negotiated features or clarifies text. A major revision may deprecate features. Every revision is listed in the [changelog](../CHANGELOG.md).
- **Frame version** (`Version` byte) changes only if the frame layout itself changes. Revision 2.0 keeps frame version 1: every new feature is negotiated with a capability token, so 1.x nodes and masters keep working unchanged.
- **Deprecation.** A deprecated feature is marked as such in this document and stays supported for at least one further major revision before it can be removed. Removal never changes the meaning of an existing field or message type; numbers are never reused.
- **Proposals** are made as issues with the "Protocol proposal" template and need a reference implementation and test vectors before they are accepted.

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

### A.9 Goodbye frame

`Goodbye { Reason = "stop" }`, transport sequence 7:

```
4c 4c 4e 4b 01 12 00 00 00 00 07 00 00 00 06   header (type 0x12, payload 6 bytes)
91 a4 73 74 6f 70                               [ "stop" ]
86 2f                                           CRC16 0x862f
```

### A.10 Error frame

`Error { Code = 4, Message = "unsupported version" }`, transport sequence 1:

`4c 4c 4e 4b 01 0b 00 00 00 00 01 00 00 00 16 92 04 b3 75 6e 73 75 70 70 6f 72 74 65 64 20 76 65 72 73 69 6f 6e 5d 79`

Payload: `92` (array of 2), `04` (code), `b3` + 19 bytes of text. CRC16 `0x5d79`.

### A.11 HelloAck rejecting an unsupported version

`HelloAck { AssignedNodeId = "", ServerTimeMs = 0, HeartbeatIntervalSeconds = 5, Accepted = false, RejectReason = "unsupported-version", Capabilities = [], SupportedVersions = [1] }`:

`97 a0 00 05 c2 b3 75 6e 73 75 70 70 6f 72 74 65 64 2d 76 65 72 73 69 6f 6e 90 c4 01 01`

`SupportedVersions` is a MessagePack bin (`c4 01 01`), not an array.

### A.12 `lz4-block` container

Input: the ASCII text `"LunaLink "` repeated 8 times (72 bytes).

`48 9f 4c 75 6e 61 4c 69 6e 6b 20 09 00 27 50 4c 69 6e 6b 20`

`48` is the ULEB128 length 72. The rest (19 bytes) is one standard LZ4 block: token `9f` (9 literals, then a match whose length continues in the next byte), the literals `LunaLink `, match offset `09 00`, length byte `27`, and the last five bytes as literals (token `50`). Any LZ4 library's block decompressor (for example `LZ4_decompress_safe` with an output size of 72) reproduces the input.

### A.13 EventItem

`EventItem { EventId = 00112233-4455-6677-8899-aabbccddeeff, SourceTagId = nil, Severity = 800, Message = "Pressure high", TimestampMs = 1767225600000, Category = nil, RequiresAck = true, Active = true }`:

`98 c4 10 33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff c0 cd 03 20 ad 50 72 65 73 73 75 72 65 20 68 69 67 68 cf 00 00 01 9b 76 da a8 00 c0 c3 c3`
