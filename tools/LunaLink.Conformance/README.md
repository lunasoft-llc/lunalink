# lunalink-conformance

Checks a LunaLink master or node against protocol revision 2.0 ([PROTOCOL.md](../../docs/PROTOCOL.md)) and prints a pass/fail report. It talks to the implementation over TCP only, so it works for any language.

## Usage

```shell
# Test a master: the tool plays a node. Every check uses a fresh NodeId.
dotnet run --project tools/LunaLink.Conformance -- master --host 10.0.0.10 --port 7788 --token <token> --report master.json

# Test a node: the tool plays a master on this port. Start the node pointed at it;
# it must publish at least one value every few seconds.
dotnet run --project tools/LunaLink.Conformance -- node --port 7788 --token <token> --timeout 60 --report node.json

# Run both suites against the .NET reference implementation (used in CI).
dotnet run --project tools/LunaLink.Conformance -- self-test
```

The exit code is 0 when every check passed or was skipped and 1 when any check failed. `--report` writes the results as JSON. A check is skipped when the implementation did not negotiate the feature it covers.

## Checks

| Suite | Check | Section |
|---|---|---|
| master | Valid Hello accepted; granted tokens are a subset of the offer | 6.1, 6.4 |
| master | Wrong token rejected and connection closed | 11.1 |
| master | Unknown frame version rejected with `SupportedVersions` | 13 |
| master | Frame before Hello answered with `Error` 3 and a close | 6.2 |
| master | Bad magic closes; a bad CRC is discarded and the stream continues | 13 |
| master | `Ping`/`Pong`, `Heartbeat`/`HeartbeatAck` | 7.8, 7.13 |
| master | Sequence rules: first, next, duplicate, gap, resync baseline, sequence 0 | 8.2 |
| master | A full window acknowledged in order | 8.1 |
| master | `lz4-block` compressed batch accepted; `no-compression` honoured | 4.2, 6.4 |
| master | Events and arrays accepted when negotiated | 8.7, 5.3 |
| master | Duplicate NodeId replaces the older session; `Goodbye` ends the session | 6.3, 7.17 |
| node | Uncompressed version-1 Hello; only registered or `x-` tokens | 7.1, 16 |
| node | Heartbeat within the granted interval | 6.6 |
| node | Consecutive `NodeSequence`; retry of the same sequence after `Accepted = false` | 8.1, 8.2 |
| node | Never more unacknowledged batches than the granted window | 8.1 |
| node | `BrowseReq` answered with the same `RequestId` | 7.18 |
| node | Reconnects after `Error` 8 and resumes the sequence instead of restarting it | 6.6, 8.6 |

## Results (2026-12-03)

| Implementation | Suite | Result |
|---|---|---|
| LunaLink .NET 2.0.0 master | master | 17 passed |
| LunaLink .NET 2.0.0 node | node | 8 passed |
| lunalink-python node | node | 8 passed |
| lunalink-go gateway | node | 7 passed, 1 skipped (no `browse-v1`) |
| lunalink-esp32 0.2.0 C node (host build), 2.0 features on | node | 8 passed |
| lunalink-esp32 0.2.0 C node (host build), no optional features | node | 7 passed, 1 skipped (no `browse-v1`) |

The C node runs this suite in the CI of the lunalink-esp32 repository.

Write idempotency and expiry are covered by the reference test suite and the ESP32 interop harness; they are not yet part of this tool.
