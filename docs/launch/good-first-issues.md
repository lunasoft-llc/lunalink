# Good first issues (drafts)

Issue texts ready to paste into GitHub. Each is small, self-contained and has a clear way to check it. Suggested labels: `good first issue`, plus the one given.

---

## 1. Document the missing options in the README configuration table

**Label:** `documentation`

The configuration table in the README lists most `LunaLinkOptions` properties, but these are missing:

- `DetailedRejectReasons` (master, added in 2.0.1)
- `EnableTcpKeepAlive`
- `ForwardSubscribedValues` (master)
- `AcceptMasterDeltas` (node)
- `HistorySyncStatePath` (node)
- `HealthOutboxBatchThreshold` (node health check)

Add a row for each with its default, the side it applies to and a one-line description taken from the XML comments in `LunaLinkOptions.cs`.

**Files:** `README.md` (section "Configuration"), `LunaLinkOptions.cs` (read only).

**Done when:** every public settable property of `LunaLinkOptions` except obsolete ones and certificate objects set in code appears in the table.

---

## 2. Run the Docker demo in CI

**Label:** `ci`

`demo/docker-compose.yml` starts a master, two nodes and Toxiproxy, cuts the network and exits with code 0 only when no batch was lost or duplicated. Add a job to `.github/workflows/ci.yml` that runs it on every pull request:

```shell
cd demo
docker compose up --build --abort-on-container-exit --exit-code-from master
```

**Files:** `.github/workflows/ci.yml`.

**Done when:** the job passes on `main`, and fails if you break the demo on purpose (for example by setting `DEMO_BATCHES` differently for master and nodes).

---

## 3. Show an idempotent remote write in the demo

**Label:** `demo`

The demo only shows telemetry. Extend it so that, after the network comes back, the master writes a setpoint tag on `node-1` with `LunaLinkNodeTracker.SendWriteCommandWithResultAsync`, then sends the same command ID again and prints that the node returned the stored result instead of applying the write twice.

**Files:** `tools/LunaLink.Demo/Program.cs`, `demo/README.md`.

**Done when:** `docker compose up` prints both write results, the node applies the write once, and the summary still reports 0 lost and 0 duplicates.

---

## 4. Add a slow-link scenario to the demo

**Label:** `demo`

`demo/network.sh` only cuts links. Toxiproxy can also add latency and limit bandwidth. Add an optional scenario, selected with an environment variable such as `SCENARIO=slow`, that adds 300 ms of latency and a bandwidth limit for a few seconds instead of cutting the links.

**Files:** `demo/network.sh`, `demo/docker-compose.yml`, `demo/README.md`.

**Done when:** `SCENARIO=slow docker compose up` completes with 0 lost and 0 duplicates, and the default scenario is unchanged.

---

## 5. Machine-readable benchmark output

**Label:** `tools`

`tools/LunaLink.Benchmarks` prints Markdown tables. Add a `--json <file>` option that also writes the results (scenario, parameters, batches/s, values/s, latency percentiles, environment) as JSON, so that results can be compared between versions.

**Files:** `tools/LunaLink.Benchmarks/Program.cs`, `docs/benchmarks.md` (mention the option).

**Done when:** `dotnet run -c Release --project tools/LunaLink.Benchmarks -- latency --seconds 5 --json out.json` writes a valid JSON file with the same numbers as the table.

---

## 6. Make publishing safe right after `LunaLinkClient.StartAsync`

**Label:** `bug`

`LunaLinkClient` opens its outbox inside `ExecuteAsync`. An application that calls `SendTagDeltaAsync` immediately after `StartAsync` can reach the outbox before it is open and get `InvalidOperationException: Outbox is not initialized.` The README sample works around this by calling `outbox.InitializeAsync()` first. Make `SendTagDeltaAsync` and `SendEventAsync` wait for the outbox to be initialized instead.

**Files:** `LunaLinkClient.cs`, `LunaLinkOutbox.cs`, a new test in `tests/LunaLink.Tests/ReliabilityTests.cs`.

**Done when:** a test that starts a client and publishes without calling `InitializeAsync` passes reliably (run it in a loop), and the existing tests still pass.

---

## 7. Add a CHANGELOG check to pull requests

**Label:** `ci`

The release workflow takes its notes from `CHANGELOG.md`. Add a CI step that fails a pull request which changes files outside `docs/`, `demo/` and `.github/` without touching `CHANGELOG.md`, unless the pull request has a `no-changelog` label.

**Files:** `.github/workflows/ci.yml`.

**Done when:** the check fails on a test PR without a changelog entry and passes once the entry or the label is added.
