# LunaLink changelog

This file lists every revision of the protocol specification ([docs/PROTOCOL.md](docs/PROTOCOL.md)) and every release of the .NET reference library. The versioning and deprecation rules are in section 17 of the specification.

## LunaLink 2.0.3 (2026-12-09)

Documentation release. No library or protocol change; the package is republished so its README matches the repository.

- README: the configuration table now lists every setting bound from configuration, including `DetailedRejectReasons` (added in 2.0.1), `EnableTcpKeepAlive`, the TLS certificate settings, `ForwardSubscribedValues`, `AcceptMasterDeltas`, `HistorySyncStatePath` and `HealthOutboxBatchThreshold`.
- README, demo and benchmarks: no explicit `outbox.InitializeAsync()` call, which is not required since 2.0.2.

### Repository

- The libFuzzer run moved to its own weekly workflow and keeps its grown corpus between runs.
- The NuGet publish workflow fails the step when any `dotnet` command fails.

## LunaLink 2.0.2 (2026-12-05)

Two fixes in the node outbox. No protocol change.

- Fix: queueing into a large outbox no longer slows down. Every enqueue applies the retention rule, which scanned the whole outbox because `created_at` had no index; with 20,000 pending batches the queue rate fell from about 1,100 to about 100 batches/s. The outbox now has an index on `created_at`, created automatically when an existing outbox is opened.
- Fix: publishing right after `LunaLinkClient.StartAsync` no longer throws `InvalidOperationException: Outbox is not initialized.` Since .NET 10, `BackgroundService.StartAsync` returns before `ExecuteAsync` has opened the outbox. `LunaLinkOutbox` now opens itself on the first enqueue, and `InitializeAsync` can be called concurrently: every caller waits for the same initialization. Calling `InitializeAsync` first is still allowed but no longer required.

### Repository

- `demo/`: a one-command Docker demo (one master, two nodes, Toxiproxy) that cuts the network and shows 0 lost and 0 duplicated batches.
- `tools/LunaLink.Benchmarks` (`lunalink-bench`): throughput, end-to-end latency and outbox drain measurements against a real master and real nodes. Results in [docs/benchmarks.md](docs/benchmarks.md).
- Release workflow: pushing a `v*` tag builds, tests and packs, creates a GitHub Release from the matching section of this file, and pushes to NuGet when the `NUGET_API_KEY` secret is set.
- The README opens with the demo, a comparison with MQTT + Sparkplug B and OPC UA, and a minimal code sample. The release notes moved from the README to this file.

## LunaLink 2.0.1 (2026-12-03)

Closes finding L6 of the [2.0 security review](docs/security-review-2.0.md). No protocol change.

- A refused `Hello` no longer tells the node whether its NodeId exists or is disabled: `unknown-node`, `node-disabled` and `invalid-credentials` are all sent as `invalid-credentials`. The log and the `lunalink.master.hello_rejected` metric keep the precise code. Set `DetailedRejectReasons = true` for the 2.0.0 behaviour.
- Text supplied by a node (NodeId, node name, tag names, `Error` messages) is logged with control characters replaced and cut to 128 characters, so it cannot forge log lines.
- A failed `HistoryBatch` is answered with `Error = "processing-failed"`; the application's exception text stays in the master log.
- A master that cannot listen on its port (for example because the port is taken) now logs a critical error. Without a generic host the failure used to be silent.

### Extensions (preview)

- `LunaLink.Bridge.Mqtt`: a heartbeat no longer makes the bridge send a new NBIRTH. The master calls `OnNodeHelloAsync` at every heartbeat, and the bridge took each call for a reconnect. Found by testing with an independent Sparkplug B host (pysparkplug).
- `extensions/interop`: checks of the OPC UA facade with asyncua and of the Sparkplug B bridge with pysparkplug and Mosquitto.

## Protocol revision 2.0 and LunaLink 2.0.0 (2026-12-03)

The frame version stays `1`. Every new feature is negotiated with a capability token, so 1.x nodes and masters keep working with 2.0 peers.

### Security

- Per-node credentials (section 11.1): authentication modes `Shared`, `PerNode` (token hashes per NodeId in a node registry, two hashes allowed during rotation) and `Certificate` (client certificate whose CN or SAN URI `urn:lunalink:node:<id>` names the node).
- Per-node authorization (section 11.2): owned tag patterns per node, with `Off`, `Log` and `Reject` modes; writes to tags that are not writable are refused on the master.
- Pre-authentication limits (section 6.7): unauthenticated connections per IP and in total, with the oldest evicted first, and an exponential lockout after failed `Hello` attempts.
- Rejection reasons are standardized (`unsupported-version`, `node-id-required`, `invalid-credentials`, `unknown-node`, `node-disabled`, `certificate-mismatch`, `invalid-capability`, `leased-by-other-master`).
- TLS 1.3 with mutual TLS on the ESP32 node.

- Fixes from the [2.0 security review](docs/security-review-2.0.md): the 1.x compression container is decoded with its size checked before allocation, frames are limited to 64 KiB before `Hello`, TLS handshakes count against the pre-authentication limits, tag ownership binds TagIds, write acks are bound to the target node, subscriptions are authorized (`ReadableTags`), slow subscribers no longer make the master buffer without limit, certificate pinning and the client authentication EKU are enforced, and registry changes apply to live sessions.
- The master now loads `CertificatePath` and `ClientCertificateAuthorityPath` itself (in 1.x only the node did).

### Liveness

- Dead-node detection (section 6.6): the master marks a node offline after a configurable number of missed heartbeats and reports the reason (`HeartbeatTimeout`, `Goodbye`, `Replaced`, `ConnectionLost`, `ProtocolError`, `ServerStopping`).
- New message `Goodbye (0x12)` for planned shutdowns (token `goodbye`).
- Clock-skew detection: the master compares the node time in `Heartbeat` with its own and can mark values from a skewed node as uncertain.

### Protocol

- Version check and `Error (0x0B)` with codes 1 to 9 before closing on a protocol violation (section 13). `HelloAck` gains `SupportedVersions` (key 6).
- Windowed delivery `window=<n>` with go-back-N (section 8.1).
- Portable compression container `lz4-block`: ULEB128 length and a standard LZ4 block (section 4.2.1).
- `no-crc` on TLS connections (section 3.3).
- Master to node `TagDelta` defined as forwarding of subscribed values owned by other nodes (`master-delta`, section 7.3).
- Tag metadata in the inventory (path, range, writable flag, deadband) and `BrowseReq (0x13)` / `BrowseResp (0x14)` (`browse-v1`).
- Events and alarms carried in `TagDelta` key 4 with deduplication by EventId, and `EventAck (0x15)` (`events-v1`, section 8.7).
- Data types 10 to 13: `Int64Array`, `Float64Array`, `StringArray`, `Blob` (`arrays-v1`).
- Master failover with a shared inbox and leases (section 8.8).
- A batch whose processing fails is refused with `processing-failed` and retried by the node (section 8.2).
- `IsFragment` is removed; the flag bit is reserved.
- New sections: capability token registry (16) and versioning and deprecation policy (17). Section 15 "Known gaps" is now empty.
- Appendix A gains vectors for `Goodbye`, `Error`, a rejecting `HelloAck`, the `lz4-block` container and `EventItem`.

### .NET library

- `ILunaLinkServerCallback.ProcessBatchAsync(nodeId, nodeSequence, points, ct)`; the per-value `ProcessDataPointAsync` is obsolete and still called by the default implementation.
- `ILunaLinkInboxStore` with the SQLite default, and `ILunaLinkTransactionalInbox` for exactly-once processing in the application's own database.
- Metrics (`System.Diagnostics.Metrics` meter `LunaLink`), tracing (`ActivitySource` `LunaLink`) and health checks for master and node.
- Node registry (in memory or JSON file, reloaded on change), node status API, browse API, event API.
- Decoders reject a nil message or nil array element as a decode failure (found by fuzzing).
- `IsChaosMode` is removed; tests use an internal fault injector.
- New tools: `lunalink-conformance` (conformance suite for masters and nodes), a SharpFuzz harness and a Wireshark dissector.

### Breaking changes for library users

- `LunaLinkOptions.IsChaosMode` is removed.
- `LunaLinkInbox` is replaced by `LunaLinkSqliteInboxStore`.

## LunaLink 1.2.0

- **Free and open source.** LunaLink is now MIT licensed. The 50-tag limit, license keys, online validation and obfuscation are gone, and the offline outbox works for everyone. `LunaLinkOptions.LicenseKey` is ignored and marked obsolete.

## Protocol revision 1.1 and LunaLink 1.1.x

- Capability negotiation (`caps-v1`, `no-compression`, `max-payload=<n>`). A node can ask the master never to compress frames and to keep every payload under a size it chooses. Snapshots and broadcasts are split to fit. This opens LunaLink to microcontroller nodes.
- Durable outbox with `NodeSequence`, master inbox, resync baseline, idempotent writes with `CommandId`, historian backfill.
- Hardened master: requests are served only after a successful Hello, rejected and silent connections are closed, and stale connections no longer remove a reconnected node.
- Outbox fix: an outbox that once reached its size limit accepts new batches again after it drains.
- 1.1.1: the package declares its `Microsoft.Extensions` dependencies, so it also builds in projects without the generic host.
- 1.1.3: stopping a `LunaLinkClient` closes its connection, so the master sees the node go offline immediately instead of when the process exits.
- 1.1.4: LunaLink no longer stores its databases in the working directory on Linux hosts without `~/.local/share`; see [Data directory](README.md#data-directory).

## Protocol revision 1.0

- Initial frame format, MessagePack payloads, LZ4 compression and the core message set.
