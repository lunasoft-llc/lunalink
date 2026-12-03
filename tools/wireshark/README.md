# LunaLink Wireshark dissector

A Lua dissector for the LunaLink protocol (revision 2.0, see [`docs/PROTOCOL.md`](../../docs/PROTOCOL.md)).
It decodes frames and MessagePack payloads so that a field engineer can debug a node without reading hex.

## What it shows

- Frame header: magic, version, message type (names for `0x01` to `0x15`), flag bits (`Compressed`, `RequiresAck`, reserved), transport sequence, payload length, CRC16.
- CRC16 validation. A mismatch is an **error** expert item (`lunalink.crc.bad`). A CRC of `0x0000` is shown as "no-crc, not validated" (section 3.3); this can be switched off in the preferences.
- Every message of section 7 with its fields by name: `Hello`, `HelloAck`, `TagDelta` (with `TagDeltaItem` and `EventItem` lists), `TagDeltaAck`, `TagWriteCmd`, `TagWriteAck`, `Heartbeat` (with device and tag inventory), `HeartbeatAck`, `SnapshotReq`, `SnapshotResp`, `Subscribe`, `Error` (code names), `Ping`, `Pong`, `Ack`, `HistoryBatch`, `HistoryBatchAck`, `Goodbye`, `BrowseReq`, `BrowseResp`, `EventAck`.
- Tag GUIDs in text form, converted from the .NET byte order (section 5.2).
- `ValueBytes` decoded by `DataType` (Bool, Int16 to UInt32, Float32, Float64, String, Enum, Json, the array types and Blob). Timestamps are shown as milliseconds plus a UTC date.
- Compressed payloads (`Compressed` flag) are decompressed with a pure Lua LZ4 block decoder. Both containers are supported: the portable `lz4-block` container (section 4.2.1) and the K4os `LZ4Pickler` container (section 4.2). The dissector remembers the capabilities seen in `Hello` and `HelloAck` per TCP stream to decide which container comes first, and falls back to the other one if the first does not produce a valid MessagePack array. If neither works, the payload is marked as undecoded with an expert warning.
- The info column summarises each frame (direction `N>M` or `M>N`, message name, sequence numbers, `RESYNC`, `DUP`, `REJECTED`, `[BAD CRC]`, `[lz4]`).
- Expert info for: bad CRC, bad magic, unsupported version, oversize `PayloadLen`, unknown message type, `Error` frames, rejected `HelloAck`, `TagDeltaAck` with `Accepted = false` or `Duplicate`, resync baselines, undecodable payloads.
- TCP reassembly: frames split across segments, and several frames in one segment, are handled with `dissect_tcp_pdus`.

## Install

Copy `lunalink.lua` to the personal plugin folder of Wireshark:

| OS | Folder |
|---|---|
| Windows | `%APPDATA%\Wireshark\plugins\` |
| Linux, macOS | `~/.local/lib/wireshark/plugins/` (or `~/.config/wireshark/plugins/`) |

Restart Wireshark. Alternatively load it for a single run:

```
tshark -X lua_script:lunalink.lua -r capture.pcap -V
wireshark -X lua_script:lunalink.lua capture.pcap
```

Lua must be enabled in your Wireshark build. Wireshark disables Lua when it runs as root, so use a normal user (this matters in containers).

## Port

The dissector is registered for TCP port **7788**. Change it in *Edit > Preferences > Protocols > LunaLink*, or use *Analyze > Decode As*. The port also decides the direction shown in the info column (frames sent to the configured port are node to master).

## Limits

- TLS traffic cannot be decoded. Capture on a plaintext link, or decrypt with a key log file (`SSLKEYLOGFILE`) and let Wireshark decode the TLS layer first: LunaLink then needs "Decode As" for the decrypted stream.
- Capabilities are learned from the `Hello` and `HelloAck` frames of the capture. When the capture starts after the handshake, the dissector tries both compression containers.
- A frame whose magic is wrong stops decoding for the rest of that TCP segment, because the stream cannot be resynchronised (section 13).
- Maps in MessagePack are not valid in LunaLink; they are skipped, not shown.
- Written for Wireshark 3.x and 4.x; tested with TShark 4.4.19 (Lua 5.4).
