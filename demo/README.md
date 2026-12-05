# LunaLink demo: a network outage with no lost data

One master, two edge nodes and a flaky network between them, started with one command. No .NET SDK and no Windows needed: only Docker (Linux, macOS or Windows).

```text
 node-1 ──┐
          ├──> network (Toxiproxy) ──> master
 node-2 ──┘     cuts the links for 5 s
```

## Run it

1. Clone the repository and enter this folder:

   ```shell
   git clone https://github.com/lunasoft-llc/lunalink.git
   cd lunalink/demo
   ```

2. Start everything. The first run builds the images, which takes a minute or two:

   ```shell
   docker compose up
   ```

3. Watch the run (about 15 seconds):
   - each node publishes 300 batches (temperature, pressure and a batch counter) at 25 batches per second;
   - after 4 seconds the `network` container drops both links for 5 seconds: the nodes print `link DOWN` and their SQLite outbox grows;
   - when the links come back, each node reconnects and replays its outbox in order;
   - the master prints a summary and every container exits.

4. Read the summary. A successful run ends with:

   ```text
   RESULT: 0 lost, 0 duplicates. 600 of 600 batches processed exactly once.
   ```

   `lost` counts counter values that never reached the master application. `duplicates` counts batches that reached it more than once. "Resent after reconnecting and dropped by sequence number" shows batches the nodes sent again because their acknowledgement was lost in the outage; the master recognized and discarded them.

5. Clean up:

   ```shell
   docker compose down
   ```

## Change the scenario

Every setting is an environment variable:

```shell
DEMO_BATCHES=1000 DEMO_RATE=50 CUT_AFTER=5 CUT_FOR=15 docker compose up
```

| Variable | Default | Meaning |
|---|---:|---|
| `DEMO_BATCHES` | `300` | Batches each node publishes |
| `DEMO_RATE` | `25` | Batches per second per node |
| `CUT_AFTER` | `4` | Seconds before the links are cut |
| `CUT_FOR` | `5` | Seconds the links stay down |

`docker compose up --build` rebuilds the image after you change the library or the demo code.

## What is in the box

- [`../tools/LunaLink.Demo`](../tools/LunaLink.Demo): the demo app. `master` mode is a `LunaLinkServer` whose callback records every NodeSequence and counter value it receives; `node` mode is a `LunaLinkClient` that publishes the same simulated process as the [Windows Forms examples](https://github.com/lunasoft-llc/lunalink-examples).
- [`network.sh`](network.sh): runs [Toxiproxy](https://github.com/Shopify/toxiproxy) between each node and the master, and disables the proxies to cut the links.
- The nodes set `OutboxReplayCollapseThreshold = 0`, so every buffered batch is replayed. With the library default, a backlog of 1,024 batches or more is replaced by a full-state resync, which keeps the latest value of each tag but not the intermediate ones (see [Reliability guarantees](../README.md#reliability-guarantees)).
- Data lives in `tmpfs`, so every `docker compose up` starts from empty outboxes and an empty master inbox.

## Record the GIF

[`demo.tape`](demo.tape) is a [VHS](https://github.com/charmbracelet/vhs) script that records `docs/assets/demo.gif` (about 15 seconds, 1280×800, roughly 116 columns). Run it from the repository root with VHS installed locally:

```shell
vhs demo/demo.tape
```

or with the VHS container image plus the Docker CLI, talking to your Docker daemon through its socket:

```shell
cat > /tmp/vhs-docker.Dockerfile <<'DOCKERFILE'
FROM ghcr.io/charmbracelet/vhs
COPY --from=docker:cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:cli /usr/local/libexec/docker/cli-plugins/ /usr/local/libexec/docker/cli-plugins/
DOCKERFILE
docker build -t vhs-docker -f /tmp/vhs-docker.Dockerfile /tmp
docker run --rm -v "$PWD:/vhs" -v /var/run/docker.sock:/var/run/docker.sock vhs-docker demo/demo.tape
```
