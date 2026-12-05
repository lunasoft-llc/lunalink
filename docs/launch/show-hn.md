# Show HN (draft, not posted)

## Title

```
Show HN: LunaLink, store-and-forward SCADA telemetry that survives flaky links
```

(78 characters. Shorter fallback: `Show HN: LunaLink, lossless edge-to-SCADA telemetry over flaky links` (68).)

URL: https://github.com/lunasoft-llc/lunalink

## First comment

I work on SCADA software, and one problem kept coming back: edge gateways sit on cellular or plant Wi-Fi, the link drops for a few seconds or a few hours, and values disappear. MQTT QoS tells you the broker got a message, not that the application on the other side stored it, and the buffering on the edge is left to whoever writes the gateway.

LunaLink is a small binary protocol and a .NET library for that one link. A node writes every batch to a SQLite outbox and deletes it only after the master application has processed it. Each batch has a durable per-node sequence number, so the master drops resends and reports gaps, also across restarts. Remote writes carry a command ID and an expiry, so a write retried after a reconnect returns its stored result instead of running twice.

The quickest way to see it is the Docker demo: one master, two nodes and Toxiproxy cutting the links for five seconds. It ends with a count of lost and duplicated batches (0 and 0):

    git clone https://github.com/lunasoft-llc/lunalink && cd lunalink/demo && docker compose up

Besides the .NET master and node there are nodes in C for ESP32 (ESP-IDF component, optional flash outbox), Python and Go, a public spec, a conformance tool, a Wireshark dissector and a fuzz harness. It runs in our own SCADA product.

Limitations, so you don't have to dig:

- The master is .NET only.
- Durability costs throughput. Every batch is committed with `synchronous=FULL` on both sides. On my laptop (Core Ultra 9, NVMe, Windows 11, master and nodes on one machine) that is about 250 batches/s; with 1,000 values per batch it is about 52,000 values/s. p50 latency at 100 batches/s is about 2 ms. Numbers and method: docs/benchmarks.md.
- By default a backlog of 1,024 batches or more is collapsed into one full-state resync (latest value of each tag, not the history). You can turn that off.
- The ESP32 outbox is bounded (32 batches in RAM, or 128 KB in flash); beyond that the oldest batches are dropped and the master gets a baseline. The STM32 port is compile-tested only.
- The MQTT (JSON / Sparkplug B) and OPC UA bridges are previews.

It is MIT licensed. I'd especially like to hear from people running edge telemetry in production: where would this fall short for you, and is a per-batch fsync the right default?
