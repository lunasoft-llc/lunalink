# Security review of LunaLink 2.0

| | |
|---|---|
| Scope | Protocol revision 2.0 ([PROTOCOL.md](PROTOCOL.md)), the .NET reference library 2.0.0, and the C node core of lunalink-esp32 0.2.0 (lighter pass) |
| Date | 2026-12-03 |
| Kind | **Internal review.** It was carried out with an AI-assisted reviewer working separately from the implementation, reading the code and the specification and confirming findings with small test programs. It is **not** the independent external review that roadmap item B6 calls for; that review still has to be commissioned. |

## Summary

The review found no authentication bypass, no SQL injection and no memory-safety bug in the C decoders. It found two high-severity problems in the .NET library: a pre-authentication memory bomb through the 1.x compression container, and a way around per-node tag ownership. Both are fixed in 2.0.0 together with every medium-severity finding. Most low-severity findings are fixed as well; the rest are documented below.

Each fix has a regression test in `tests/LunaLink.Tests/SecurityReviewTests.cs`.

## Findings and status

| ID | Severity | Finding | Status in 2.0.0 |
|---|---|---|---|
| H1 | High | The K4os `LZ4Pickler` length field was trusted: a 30-byte frame sent before `Hello` made the master allocate up to 2 GiB. | **Fixed.** The library decodes the container itself and checks the announced size against the receive limit before allocating. Before `Hello` the limit is 64 KiB. |
| H2 | High | A name pattern in `OwnedTags` authorized any TagId sent with a matching name, so a node could publish values for another node's TagId. Events were not checked at all. | **Fixed.** The TagId is bound to the first node that publishes it under an owned name; a TagId bound to, or explicitly listed for, another node is refused. Bindings persist in the inbox. Event `SourceTagId` is checked too (spec 11.2). |
| M1 | Medium | An unauthenticated peer could make the master allocate 4 MiB per connection with a 15-byte header. | **Fixed.** 64 KiB frame limit until `Hello` succeeds; one buffer per frame instead of three. |
| M2 | Medium | Connections stalled in the TLS handshake did not count against the pre-authentication limits. | **Fixed.** A socket counts from the moment it is accepted; the oldest is evicted. |
| M3 | Medium | Any authenticated node could answer a write command sent to another node and forge its result. | **Fixed.** A `TagWriteAck` is accepted only from the target node and with the command's `CommandId`. |
| M4 | Medium | `Subscribe` had no authorization, so a node could read every value of other nodes. | **Fixed** for nodes with a registry entry: own tags plus `ReadableTags`. Subscriptions are capped at 10 000 per node. Shared-token deployments remain unrestricted, as documented. |
| M5 | Medium | A subscriber that stopped reading made the master buffer forwarded values without limit. | **Fixed.** Forwarded values are dropped for a node whose send queue is half full (counted in `lunalink.master.forward_drops`), and a write that does not complete in 30 s closes the connection. |
| M6 | Medium | An empty `AuthToken` in shared mode accepts every node silently. | **Mitigated.** The master logs an error at startup, and a warning when TLS is off. Behaviour is unchanged for compatibility; use `AuthMode = PerNode`. |
| M7 | Medium | A registered certificate thumbprint could be skipped by connecting with the token alone. | **Fixed.** A pinned node must present its certificate. |
| M8 | Medium | Certificate mode trusted the operating system store and did not require the client authentication EKU. | **Fixed.** Certificate mode requires `ClientCertificateAuthorityPath` and TLS, and certificates must carry the client authentication EKU. Revocation is not checked; keep certificate lifetimes short. |
| L1 | Low | Per-address limits were keyed by the exact IPv6 address, and the failure table was never pruned. | **Fixed.** IPv6 is grouped by /64 and old entries are pruned. Undecodable frames before `Hello` now count as failures. Nodes behind one NAT still share a lockout. |
| L2 | Low | NodeId length and characters were unbounded. | **Partly fixed.** NodeId is limited to 128 characters without control characters. A shared-token holder can still claim another NodeId and send a large resync sequence; use per-node credentials. |
| L3 | Low | Registry changes did not affect live sessions. | **Fixed.** At each heartbeat the master closes a session whose entry was removed, disabled or had all its tokens replaced, and applies new permissions. |
| L4 | Low | A node could make a browse accumulate without bound. | **Fixed.** At most 200 000 tags and 10 000 pages. |
| L5 | Low | Node state updates from a replaced connection could overwrite a newer registration. | **Fixed.** Updates use compare-and-swap. |
| L6 | Low | `unknown-node` and `invalid-credentials` can be told apart; node-supplied text is logged unescaped; history errors return the application's exception text. | **Fixed in 2.0.1.** Refusals are sent as `invalid-credentials` (precise code in the log and metric, `DetailedRejectReasons` restores it), node text is sanitized before logging, and history errors are reported as `processing-failed`. |
| L7 | Low | Nodes executed frames received before `HelloAck`; the C node treated `ExpiresAtMs = 0` as "never expires". | **Fixed.** The .NET node and the C node (lunalink-esp32 0.2.0) ignore every frame except `HelloAck`, `Error` and `Pong` until the session is established. The C node refuses a write without expiry or without `CommandId` with `Failed`. |
| L8 | Low | The host (OpenSSL) TLS handshake of the C node had no overall deadline. | **Fixed** in lunalink-esp32 0.2.0: one total deadline (15 s by default). The ESP-IDF transport already had one. |

## Checked and found sound

- Token comparison in constant time over fixed-length SHA-256 digests, both stored digests evaluated.
- Every SQLite statement is parameterized; no file path is built from network input.
- TLS 1.3 only on both sides; certificate pinning on the node is checked before `Hello` is sent.
- Only `Hello` and `Ping` are processed before authentication; the handshake timeout is enforced.
- Frame decoding: magic, version and size checks before allocation; CRC failures keep the stream aligned.
- The `lz4-block` container validates its length and requires an exact decode.
- MessagePack decoding is bounded by the input; nil messages and nil elements are rejected (found by fuzzing).
- Sequence and lease handling match spec sections 8.2 and 8.8.
- C node decoders: fixed buffers, bounded parse pool, length-checked copies and decompression.

## Still to do

- Commission the independent external review (roadmap B6) and publish its summary here.
