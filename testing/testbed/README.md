# Local testbed

Run 10 to 100+ nodes on one PC over clearnet. Then measure how well and how fast maker announcements ("I'm ONLINE")
propagate, expire and get withdrawn ("I'm OFFLINE"), how a new taker catches up, how the network behaves under load and
churn, and how it handles a peer sending invalid messages. Simulated makers announce 1 to 4 random swap directions
(KAS, BTC, LN).

Everything is driven by the `discovery-testbed` tool, which has two backends:

| | `docker` (recommended) | `native` |
| --- | --- | --- |
| A node is | a container on a Docker bridge network (`10.77.0.0/16`) | a `p2p-market-discovery` process on its own `127.0.x.y` |
| Latency emulation (`--netem`) | yes (`tc netem` in each container) | no |
| Monitoring stack (Prometheus + Grafana) | yes (`up --monitoring`) | run `discovery-testbed exporter` yourself |
| Needs | Docker with the compose plugin | nothing beyond the build |

The scenarios, reports and checks are the same for both backends. The tool runs on the host and talks to every node
through its API socket. For Docker, each node's data directory is mounted from `testing/testbed/runs/<name>/nodes/<node>`.

## Prerequisites

Native backend: build the two binaries.

```sh
cargo build --release -p p2p-market-discovery -p discovery-testbed
alias discovery-testbed=./target/release/discovery-testbed
```

Docker backend: also install the Compose plugin and let your user reach the Docker daemon (once):

```sh
sudo apt install docker-compose-v2        # provides `docker compose`
sudo usermod -aG docker $USER             # then log out and back in
discovery-testbed build                       # builds image p2p-market-discovery-testbed:latest from testing/testbed/Dockerfile
```

Resources: each node uses about 20–25 MB of memory. With 100 nodes and the 1,000-maker load scenario, a 6-core machine
runs at full CPU. Expect latencies to include some CPU queueing at that size.

## Quick start

```sh
discovery-testbed generate --nodes 10                 # docker, writes testing/testbed/runs/docker-10 (and points testing/testbed/runs/current at it)
discovery-testbed up --monitoring                     # core nodes first, then batches; waits until everyone is meshed
discovery-testbed status                              # peers, mesh, Kademlia table, books, memory, traffic per node
discovery-testbed run propagation                     # or: discovery-testbed suite --quick
discovery-testbed down
```

For 100 nodes with Tor-like latency:

```sh
discovery-testbed generate --nodes 100 --netem tor    # testing/testbed/runs/docker-100-tor
discovery-testbed up
discovery-testbed suite
```

Natively:

```sh
discovery-testbed generate --backend native --nodes 100
discovery-testbed up && discovery-testbed suite --quick && discovery-testbed down
```

Every command works on `testing/testbed/runs/current` unless given `--dir <testbed dir>`.

## Generate options

| Option | Default | Meaning |
| --- | --- | --- |
| `--backend docker\|native` | `docker` | See above |
| `--nodes N` | 10 | Regular nodes, started by `up` |
| `--core N` | 3 | The first N nodes are the bootstrap list of every node |
| `--late N` | 2 | Extra nodes left stopped, used by `fresh-taker` |
| `--netem off\|wan\|tor` | `off` | Latency emulation (Docker only), see below |
| `--min-peers`, `--min-outbound` | 8, 4 | Written to every node config |
| `--bootstrap-mode` | off | Run the core nodes as dedicated bootstrap nodes (`bootstrap_node = true`); scenarios then measure only the other nodes |
| `--rotation-interval-secs` | 2700 | Outbound peer rotation period of every node (0 = off). Use 60 to see rotation in a short run |
| `--log-level` | `info` | Node log level (`docker logs`, or `nodes/<node>/node.log` natively) |
| `--out DIR`, `--force` | | Where to write; replace an existing testbed |

The generated node configs are ordinary `node.toml` files in `nodes/<node>/`. Edit them before `up` to try other settings.

## Latency emulation

Each container shapes its own outgoing traffic with `tc netem`, so a connection between two nodes sees the sum of both
nodes' delays.

| Profile | Per node (one way) | Between two nodes (RTT) | Loss | Rate |
| --- | --- | --- | --- | --- |
| `off` | – | < 1 ms | – | – |
| `wan` | 20–60 ms | 80–240 ms | 0.1 % | – |
| `tor` | 150–450 ms | 0.6–1.8 s | 0.5 % | 2 Mbit/s |

Each node gets a fixed delay from the range rather than per-packet jitter. Jitter would reorder TCP segments, which a
Tor circuit never does. The `tor` profile rehearses Tor timing on clearnet. It does not test the SOCKS5 path or onion
addressing: the integration tests and a real Tor network cover those. With `--netem tor` the checks use the spec's Tor
targets (15 s instead of 3 s).

Change the profile of a running Docker testbed without regenerating:
`discovery-testbed netem --profile tor [nodes...]`. A container that restarts gets its generated profile back.

## Scenarios

`discovery-testbed run <scenario> [options]` (see `--help` for each). Every run prints PASS/FAIL checks against the
specification's acceptance targets. It writes the full JSON report, with every probe, per-node figures and percentiles,
to `testing/testbed/runs/<name>/results/`. The exit code is 2 when a check fails.

| Scenario | What it does | Checks (clearnet / Tor-like) |
| --- | --- | --- |
| `propagation` | Probe `MakerOnline` announcements from fresh makers through random nodes; time until each node lists the maker | 100 % coverage; per-node p95 ≤ 3 s / 15 s |
| `expiry` | Makers announcing once with a short lifetime, never refreshing | removed everywhere ≤ 5 s after `expires_at` |
| `offline` | Makers come online, announce `MakerOffline` through another node, then the old `MakerOnline` is replayed | removed everywhere, p95 ≤ 3 s / 15 s; replay refused and not re-added |
| `fresh-taker` | Starts a late node (data wiped) while 200 makers re-announce every 60 s | every maker listed ≤ 90 s (no snapshot protocol) |
| `load` | 1,000 makers re-announcing every 60 s, plus probes | peak RSS < 200 MB and average bandwidth < 150 KB/s on the worst node; every node lists every maker; probe p95 |
| `churn` | 200 makers running; kills (or stops) 20 % of non-core nodes, restarts them | ≥ 99 % probe coverage of live nodes before, during and after; restarted nodes list every maker again within refresh + 30 s |
| `rotation` | Samples every node's outbound peers while probes run (needs `--rotation-interval-secs` at `generate`) | every node completes a rotation (for runs of at least 2.5 intervals); ≤ 1 % of samples below `min_outbound`; probe coverage and p95 unaffected |
| `join` | Stops 20 % of the nodes (or `--joiners N`), wipes their saved peers and starts them all at once, so they know only the bootstrap list | all joiners meshed within 30 s / 120 s; no connection refused by the bootstrap-list nodes (also reports their peak and settled inbound connections) |
| `adversary` | A raw GossipSub peer sends invalid announcements to 3 nodes (bad signature, no swap directions, undecodable, random bytes) | targets reject; non-targets never see one (not forwarded); attacker disconnected; nothing stored; honest traffic unaffected |

`discovery-testbed suite [--quick]` runs all of them in that order (`rotation` only when the testbed was generated with a
60–120 s rotation interval) (about 25 minutes, or 10 with `--quick`) and writes a
summary.

How the measurements work:
- **Latencies** are timed on the tool's clock, from the publish call to the moment each node reports the maker on its
  `Events` stream, so they include a few milliseconds of API overhead.
- **Bandwidth** is libp2p transport traffic of every protocol, from each node's `libp2p_bandwidth_bytes_total` counters.
- **Memory** is each node's `process_resident_memory_bytes` (Linux `VmRSS`).

Both come from each node's metrics, read through the `Metrics` API call.

## Monitoring

`discovery-testbed up --monitoring` (Docker) also starts:
- the exporter, which merges every node's metrics with a `node` label;
- Prometheus on <http://127.0.0.1:9090>;
- Grafana on <http://127.0.0.1:3000>, which opens on the "P2P makers-online testbed" dashboard. It shows nodes up,
  peers, online makers, validation outcomes, rejects by step, bandwidth, memory, maker list changes and publishes.

Natively, run `discovery-testbed exporter --listen 127.0.0.1:9500` and point any Prometheus at it.

## Other commands

```sh
discovery-testbed stop node-004 node-005      # graceful (SIGTERM / docker stop)
discovery-testbed kill node-006               # crash (SIGKILL / docker kill)
discovery-testbed start node-004 node-005 node-006
discovery-testbed up --batch 20 --batch-interval-ms 1000   # faster ramp-up
```

## Results so far (native backend, 6-core laptop)

Measured with the earlier message format, in which each message carried a maker's whole price ladder for one market
(up to 4 KiB). Announcements are smaller now, so bandwidth figures are an upper bound; the testbed has not been re-run
since the change.

| Test | 10 nodes | 100 nodes |
| --- | --- | --- |
| Propagation, time to reach every node | p95 8 ms | p95 33 ms |
| Expiry, removal after `expires_at` | max 0.41 s | max 0.50 s |
| Withdrawal (then "cancel") latency | p95 3 ms | p95 22 ms |
| Fresh taker, every maker listed (60 s refresh) | – | 54.5 s |
| Load, 1,000 makers / 60 s: RSS | – | 23–25.5 MB per node |
| Load: bandwidth per node | – | median 70 KB/s, worst 111 KB/s |
| Load: probe latency | – | p50 22 ms, p95 217 ms (CPU saturated) |
| Churn, 20 % killed for 40 s | coverage 100 % | coverage 100 %, recovered in ≤ 27 s |
| Adversary | rejected, not forwarded, disconnected | same |
| Join, 60 nodes at once: ordinary bootstrap-list nodes | – | slowest 3.1 s, 139 connections refused |
| Join, 60 nodes at once: dedicated bootstrap nodes (`--bootstrap-mode`) | – | slowest 2.1 s, 0 refused, back to 1 inbound 15 s later |
| Rotation (60 s interval, 300 s) | – | 3–5 rotations per node, no failed dials, probe p95 30 ms, coverage 100 % |

The first 100-node runs found a connection-management problem in the node, now fixed.
