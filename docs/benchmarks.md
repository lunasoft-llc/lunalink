# Benchmarks

Measured with [`tools/LunaLink.Benchmarks`](../tools/LunaLink.Benchmarks) (`lunalink-bench`), LunaLink 2.0.1 (outbox drain: 2.0.2), on 2026-12-05.

**Summary:** about 250 batches/s per master on a laptop NVMe SSD with every batch fsynced; 52,000 to 107,000 values/s with 1,000 values per batch; p50 end-to-end latency of 2 ms (Windows) to 4 ms (Linux VM) at 100 batches/s. The batch rate is limited by durable SQLite commits, not by the protocol or the CPU.

## What is measured

`lunalink-bench` starts a real `LunaLinkServer` and real `LunaLinkClient` instances in one process and connects them over loopback TCP. Nothing is mocked: every node has its own SQLite outbox and the master its SQLite inbox, all with the library defaults (`journal_mode=WAL`, `synchronous=FULL`, delivery window 16, no TLS). The nodes set `OutboxReplayCollapseThreshold = 0`, so every batch is delivered.

| Scenario | How |
|---|---|
| Throughput | N nodes publish batches as fast as they can, with the outbox backlog capped at 2,000 batches so the run measures delivery, not only inserts. Batches and values processed by the master callback are counted for 20 s after a 3 s warm-up. |
| End-to-end latency | One node publishes 100 batches/s for 20 s after a 2 s warm-up. Each batch carries a `Stopwatch` timestamp taken just before `SendTagDeltaAsync`; the master callback computes the elapsed time. So the latency includes the outbox insert, the send, the master inbox check and commit, and the callback, but not the acknowledgement back to the node. |
| Outbox drain | The master is down while one node queues 20,000 batches of 10 values. Then the master starts, and the time from the first to the last batch arriving at the master callback is measured. |

Master, nodes and all SQLite files share one machine and one disk, so they compete for the same fsyncs. In a real deployment each node writes to its own storage.

## Results

### Windows 11, laptop

- CPU: Intel Core Ultra 9 185H (22 logical processors), NVMe SSD
- OS: Windows 11 (10.0.26300), x64
- Runtime: .NET 10.0.15, server GC

| Throughput | Batches/s | Values/s |
|---|---:|---:|
| 1 node, 10 values per batch | 243 | 2,429 |
| 4 nodes, 10 values per batch | 249 | 2,491 |
| 4 nodes, 100 values per batch | 156 | 15,586 |
| 4 nodes, 1,000 values per batch | 52 | 52,074 |

| Latency, 100 batches/s, 10 values per batch | Samples | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| | 2,000 | 1.99 ms | 4.72 ms | 8.86 ms | 13.15 ms |

| Outbox drain, 20,000 batches of 10 values | Seconds | Batches/s | Values/s |
|---|---:|---:|---:|
| Queue while the master is down | 17.7 | 1,127 | 11,273 |
| Replay after the master starts | 50.2 | 398 | 3,981 |

### Linux in a Docker Desktop VM, same laptop

- CPU: same, as seen by the Docker Desktop WSL 2 VM (22 logical processors)
- OS: Ubuntu 24.04.5 LTS container (`mcr.microsoft.com/dotnet/sdk:10.0`), x64, container file system on the VM's virtual disk
- Runtime: .NET 10.0.15, server GC

| Throughput | Batches/s | Values/s |
|---|---:|---:|
| 1 node, 10 values per batch | 149 | 1,485 |
| 4 nodes, 10 values per batch | 232 | 2,322 |
| 4 nodes, 100 values per batch | 194 | 19,400 |
| 4 nodes, 1,000 values per batch | 107 | 106,767 |

| Latency, 100 batches/s, 10 values per batch | Samples | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| | 2,000 | 3.71 ms | 58.34 ms | 68.32 ms | 105.59 ms |

| Outbox drain, 20,000 batches of 10 values | Seconds | Batches/s | Values/s |
|---|---:|---:|---:|
| Queue while the master is down | 26.2 | 763 | 7,628 |
| Replay after the master starts | 105.2 | 190 | 1,902 |

No run delivered a batch twice to the master callback, and the drain runs delivered all 20,000 batches.

## Reading the numbers

- **The batch rate is bound by fsync.** Each batch is committed on the node when it is queued, when its send attempt is recorded and when it is deleted, and once more in the master inbox, each time with `synchronous=FULL`. One node and four nodes reach almost the same total on Windows because they share one disk. Larger batches cost little more per commit, which is why values/s grows almost tenfold from 100 to 1,000 values per batch. If you sample many tags, send one batch per scan cycle rather than one per value.
- **The Linux latency tail comes from the VM's disk.** The p50 is close to Windows, but p95 and p99 are 60 to 70 ms, which matches slow fsyncs on the Docker Desktop virtual disk. These numbers say little about Linux on bare metal; a run on real Linux hardware would be a better reference.
- **Queueing no longer slows down as the outbox grows.** Up to 2.0.1, every enqueue applied the retention rule with a full scan of the outbox, because `created_at` had no index. The queue rate fell from about 1,100 batches/s with an empty outbox to about 100 batches/s at 20,000 pending batches (170 batches/s on average over the whole 20,000-batch run on Windows, 250 on Linux). With the index added in 2.0.2, the rate stays at about 1,100 batches/s throughout; the drain tables above were measured with the fix.
- These are single-machine numbers with no network latency. Over a real link, the delivery window (16 batches by default) decides how much of the round trip is hidden.

## Run it yourself

```shell
# every scenario with the defaults (a few minutes)
dotnet run -c Release --project tools/LunaLink.Benchmarks -- all

# one scenario with your own parameters
dotnet run -c Release --project tools/LunaLink.Benchmarks -- throughput --nodes 4 --tags 100 --seconds 20
dotnet run -c Release --project tools/LunaLink.Benchmarks -- latency --rate 100 --tags 10 --seconds 20
dotnet run -c Release --project tools/LunaLink.Benchmarks -- drain --batches 20000 --tags 10
```

The tool prints Markdown tables with the environment at the top. Please include that header when you share results.
