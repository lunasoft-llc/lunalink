---
title: Building a lossless store-and-forward protocol in C#
published: false
tags: dotnet, csharp, iot, sqlite
---

<!-- Draft for dev.to. Not published. Check the numbers against docs/benchmarks.md before posting. -->

Industrial telemetry has an unglamorous failure mode. A gateway next to a PLC reads values every second and sends them to a SCADA master over cellular, radio or plant Wi-Fi. The link drops for ten seconds, or for an hour. When it comes back, the trend in the control room has a flat line or a hole, and nobody can say which values were lost.

I maintain [LunaLink](https://github.com/lunasoft-llc/lunalink), an open source (MIT) protocol and .NET library for exactly that link. This post walks through how it gets from "the TCP write succeeded" to "the master application processed every batch exactly once", and what that costs.

## The goal, stated precisely

"Lossless" is easy to claim and hard to define. LunaLink aims for this:

1. A value handed to the node library is never dropped silently. It either reaches the master application, or the master is told what is missing.
2. The master application sees each batch once, in order, per node.
3. Both hold across network drops and restarts of either side.

The edge cases are where the design lives: the master crashes after processing a batch but before acknowledging it; the node crashes after sending but before recording the ack; the master is reinstalled with an empty database while the node still has a backlog.

## 1. Persist before you send

The node never sends a value straight from memory. `SendTagDeltaAsync` writes the batch to a SQLite outbox first and only then wakes the sender:

```csharp
// Persist first. The batch remains on disk until the master confirms application processing.
await _outbox.EnqueueBatchAsync(deltaItems, ct);
KickReplay(ct);
```

The outbox assigns the batch its `NodeSequence` in the same transaction that inserts it. The next sequence number lives in a `metadata` row, so numbering survives restarts and there is never a moment where a batch exists without a number, or a number was handed out without a batch:

```sql
CREATE TABLE metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sequence INTEGER,          -- unique index
    payload BLOB NOT NULL,     -- MessagePack
    created_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    item_count INTEGER NOT NULL DEFAULT 1
);
```

The database runs with `journal_mode=WAL` and `synchronous=FULL`. That last setting is the expensive one, and I come back to it below.

## 2. Acknowledge processing, not receipt

A TCP ack, or an MQTT PUBACK, says that bytes arrived. It says nothing about whether your historian stored them. LunaLink's `TagDeltaAck` is sent by the master only after the application callback has returned:

```csharp
public Task ProcessBatchAsync(string nodeId, long nodeSequence,
    IReadOnlyList<LunaLinkDataPoint> points, CancellationToken ct)
{
    // store the batch; when this returns, the master records the sequence and acknowledges
}
```

If the callback throws, the master answers `processing-failed` and the node keeps the batch and retries. The node deletes a batch from its outbox only on a positive ack.

## 3. A per-node sequence turns retries into a non-problem

Every retry design has to deal with duplicates. LunaLink keeps, per node, the last processed sequence in a master-side inbox (SQLite by default). Each incoming batch gets one of three decisions:

```csharp
var expected = last + 1;
if (sequence <= last) return Duplicate;  // ack again, do not call the application
if (sequence != expected) return Gap;    // refuse, tell the node what was expected
return Accept;
```

A duplicate is acknowledged again but not passed to the application, so a node that lost an ack in an outage simply moves on. A gap is refused with the expected sequence, so the node replays from there. If the node no longer has the missing batches, it sends a full-state baseline (the current value of every tag) and the master accepts it as a resync, reporting the gap to the application instead of hiding it.

One subtle case: a master with no record of a node (a fresh install, say) accepts the first sequence it sees as the baseline. Refusing would leave a node with a backlog stuck forever.

## 4. Don't wait a round trip per batch

Stop-and-wait over a 600 ms link replays a backlog painfully slowly. Protocol 2.0 added windowed delivery: the node sends up to `window` batches (16 by default, negotiated in the handshake), then collects the acks in order. If one is refused, it goes back to that batch and resends from the outbox (go-back-N). In our tests that replays a backlog over a 600 ms link more than ten times faster than stop-and-wait. Ordering stays intact because the master only ever accepts `last + 1`.

## 5. At least once, or exactly once if you want it

There is still a window: the master processed a batch, then crashed before recording the sequence. On restart the node resends it and the application sees it twice. Out of the box, delivery to your callback is therefore at least once, and the README says so.

For exactly once, implement `ILunaLinkTransactionalInbox` on your own store, and the master hands you the sequence to commit in the same database transaction as the values. Then "processed" and "recorded" cannot diverge.

## 6. Remote writes are the same problem in reverse

A master writes a setpoint, the link drops, and the master does not know whether the node applied it. Retrying blindly could apply it twice. LunaLink write commands carry a `CommandId` and an expiry. The node records `Unknown` for the command ID in SQLite before it calls your write callback, then stores the final result. A retried command with the same ID returns the stored status instead of running again, and `QueryWriteResultAsync` asks for the outcome without executing anything. An expired command that the node has never seen is refused.

## What it costs

Durability is not free. Every batch is committed with an fsync on the node when it is queued, again as it is sent and deleted, and once more in the master's inbox. I wrote a load test (`tools/LunaLink.Benchmarks`) that runs a real master and real nodes over loopback. On a laptop (Intel Core Ultra 9 185H, NVMe SSD, Windows 11, everything on one disk):

| Scenario | Result |
|---|---|
| End-to-end latency, 100 batches/s | p50 2.1 ms, p99 8.9 ms |
| Throughput, 10 values per batch | about 250 batches/s (2,500 values/s) |
| Throughput, 1,000 values per batch | about 52 batches/s (52,000 values/s) |
| Replay of a 20,000-batch backlog | about 380 batches/s |

The batch rate is bound by fsyncs, not by the protocol or the CPU, which is why bigger batches help so much. Full numbers, including a Linux run, and the method are in [docs/benchmarks.md](https://github.com/lunasoft-llc/lunalink/blob/main/docs/benchmarks.md). If you sample many tags, batch them per scan cycle rather than sending one batch per value.

A second trade-off: by default a backlog of 1,024 batches or more is collapsed into one full-state resync, which keeps the latest value of every tag but not the history in between. That keeps a node that was offline for a week from replaying a week of data before showing current values. If you need every value, set `OutboxReplayCollapseThreshold = 0`.

## How it is tested

- An internal fault injector cuts connections and fails outbox writes at chosen points in the integration tests.
- `lunalink-conformance` plays a master against a node, or a node against a master, over TCP only, so it tests the ESP32 C node in CI as well as the .NET one.
- A SharpFuzz/libFuzzer harness runs over the decoders. It found that a nil MessagePack message or a nil array element was accepted; decoders now reject both.

## Try it

The fastest way to see all of the above is the Docker demo, which cuts the network with Toxiproxy while two nodes publish, then prints the count of lost and duplicated batches:

```shell
git clone https://github.com/lunasoft-llc/lunalink.git
cd lunalink/demo
docker compose up
```

The spec is in [docs/PROTOCOL.md](https://github.com/lunasoft-llc/lunalink/blob/main/docs/PROTOCOL.md). Issues and criticism are welcome, especially on the fsync-per-batch default.
