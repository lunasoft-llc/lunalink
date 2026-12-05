---
title: "Your ESP32 drops Wi-Fi. Your sensor data doesn't have to."
published: false
tags: esp32, iot, embedded, opensource
---

<!-- Draft for makers (dev.to, Hackster or a blog). Not published. -->

If you have ever logged sensor data from an ESP32 over Wi-Fi, you know the graph: a smooth line, then a gap where the router rebooted, the board browned out or someone walked between the antenna and the access point. The data from those minutes is simply gone.

This article shows how to keep it with [LunaLink for ESP32](https://github.com/lunasoft-llc/lunalink-esp32), an open source (MIT) ESP-IDF component, and how it decides what to resend.

## What "keeping it" takes

Buffering values in RAM while Wi-Fi is down is the easy part. The hard parts are:

- knowing which buffered values the server actually stored, so you can delete them;
- not sending the same value twice after a reconnect, or at least letting the server spot it;
- surviving a reboot or a power cut in the middle of all that.

LunaLink handles these with three ideas: every batch of values gets a sequence number, the board keeps a batch until the server says it was *processed*, and the server remembers the last sequence it processed for each board. A resent batch is recognized and dropped; a missing one is reported.

## Set it up

You need ESP-IDF 5.4 and an ESP32 with 4 MB of flash. Create the demo project from the component registry:

```shell
idf.py create-project-from-example "lunasoft/lunalink^0.2.1:demo"
cd demo
idf.py menuconfig   # Wi-Fi credentials, master address, optional TLS and flash outbox
idf.py build flash monitor
```

The demo publishes three simulated tags every second: temperature, pressure and a setpoint that the server can write.

For the server side, the quickest option is the .NET master in the [LunaLink repository](https://github.com/lunasoft-llc/lunalink). If you just want to see store-and-forward working before touching hardware, run the Docker demo there (`cd demo && docker compose up`): it cuts the network between two simulated nodes and the master and prints how many batches were lost (0) or duplicated (0).

To add it to your own firmware instead:

```shell
idf.py add-dependency "lunasoft/lunalink^0.2.1"
```

## RAM outbox or flash outbox

By default the board keeps up to 32 unacknowledged batches in RAM. That covers short Wi-Fi drops, but not a power cut, and not a long outage.

Enable the flash outbox (`CONFIG_LL_FLASH_OUTBOX` in the demo, `ll_esp_outbox_init` in your firmware) and batches go to a log on a LittleFS partition before they are sent:

```c
ll_outbox_store_t store;
if (ll_esp_outbox_init(NULL, &store)) ll_session_set_outbox_store(&session, store);
```

Some numbers from the component's README:

- The log is 16 segments of 8 KB (128 KB). It needs a `lunalink` data partition; the demo's partition table has one of 256 KB.
- Cost: about 62 KiB of flash and 1.4 KB of static RAM.
- Flash wear: one append and one sync per batch, and the acknowledgements are recorded every 8 batches. If power is lost between two of those markers, a few acknowledged batches are sent again and the server drops them as duplicates.
- After a power cut, recovery stops at the first damaged record of a segment. The tests cut power at every byte of a record.

## What happens when even flash is full

The log is bounded on purpose: a board that is offline for a week should not wear out its flash. When the limit is reached, the oldest segment is deleted and its unacknowledged batches are counted as dropped. The server sees a sequence gap, and the board answers with a full-state baseline, the current value of every tag. You lose history from the oldest part of the outage, but you know you lost it, and current values are correct.

The sequence number itself survives reboots through an NVS high-water mark, written once every 1,000 batches to spare the flash.

## Writes from the server

The setpoint in the demo can be written by the server. Each write carries a command ID, and the board executes each ID once, even when the server retries after a reconnect, and refuses commands whose expiry has passed. That matters more than it sounds: "open valve" applied twice is not the same as applied once.

## TLS

Turn on `CONFIG_LL_USE_TLS` for TLS 1.3, with optional mutual TLS and key pinning. Measured with `idf.py size`, it adds about 126 KiB of flash and 1 KB of static RAM; the handshake heap is extra and was not measured.

## Honest limits

- The server ("master") is a .NET library. There are also Python and Go nodes if you'd rather run a gateway on a Raspberry Pi.
- There is an STM32 port, but it is compile-tested only. If you have an F4 or L4 board and want to try it, I'd love to hear how it goes.
- Delivery from the board is stop-and-wait, one batch per round trip, which is fine for sensor rates but not for high-speed logging.

## Links

- Component: https://components.espressif.com/components/lunasoft/lunalink
- ESP32 repository: https://github.com/lunasoft-llc/lunalink-esp32
- Protocol and .NET master: https://github.com/lunasoft-llc/lunalink

If you run ESP32s in the field, I'd like to know: what would stop you from using something like this, and is the flash wear trade-off right for your use case?
