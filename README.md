# p2p-market-discovery

A peer-to-peer node over Tor onion services or clearnet TCP that tells takers which market makers are online. A maker announces "I'm ONLINE" with the swap directions it serves (KAS→BTC, BTC→KAS, KAS→LN, ...) and where takers reach it; when it leaves, it announces "I'm OFFLINE". Takers keep a live list of online makers, with no central server.

The network carries no offers, prices or amounts. A taker who wants a quote asks the maker directly at its swap endpoint.

## How the network works

A satkas maker and a satkas taker each talk to their own local node through the daemon API. The nodes form the peer-to-peer network: they find each other through bootstrap nodes and Kademlia, and relay signed maker announcements over GossipSub, on a single topic (`makers-online/v1`). Every node checks every message before it stores or forwards it, so a bad message stops at the first honest node and its sender loses score.

### The messages

| Message | Meaning | Main fields |
| --- | --- | --- |
| `MakerOnline` | "I'm ONLINE" | the maker's key, `directions` (1 to 16 swap directions), `swap_endpoint`, optional `contact` and `features`, `trust_proofs`, a creation time, an expiry at most 180 s later, and a sequence number |
| `MakerOffline` | "I'm OFFLINE" | the maker's key, a creation time, and a sequence number |

Both are signed by the maker's key (secp256k1 BIP340 Schnorr, like the satkas node key, or Ed25519).

- **Swap directions** are written from the taker's side: `KAS → BTC` means a taker can swap KAS into BTC with this maker. Asset codes are 2 to 10 upper-case ASCII letters or digits (`KAS`, `BTC`, `LN`).
- **Refresh:** a maker re-announces before its announcement expires, every 60 s in the examples. The maker chooses how often; the node only enforces the limits: an announcement lives at most 180 s, and each maker gets a burst of 3 messages, then one every 10 s.
- **`trust_proofs`** is a placeholder for a future "proof of trust", such as proof of work, a bond or an attestation. Each entry is a `scheme` name plus up to 1 KiB of `data`, and there are at most 4. Nodes relay every scheme unchanged, so takers can judge makers by these proofs once a scheme is defined. In this version they are always empty.

### 1. Joining the network

Every node, maker's or taker's or relay-only, joins the same way. The bootstrap node can be a dedicated one (`bootstrap_node = true`) or an ordinary node listed in `[bootstrap] peers`.

```mermaid
sequenceDiagram
    autonumber
    participant N as Maker / taker node
    participant B as Bootstrap node
    participant P as Other nodes

    N->>B: Connect (address from the bootstrap list or peers.json)
    B-->>N: Peer addresses (Kademlia)
    B--xN: Hang up after a few seconds (dedicated bootstrap node)
    loop Until 8 peers, 4 of them outbound
        N->>P: Connect to discovered peers
    end
    N->>P: Join the makers topic (GossipSub)
    loop While running
        N->>P: Ping, discover new peers, rotate one outbound peer every ~45 min
    end
```

### 2. Announcing and following makers

```mermaid
sequenceDiagram
    autonumber
    participant M as satkas maker
    participant MN as Maker's node
    participant P as Other nodes
    participant TN as Taker's node
    participant T as satkas taker

    Note over M,TN: Part 1: the maker says it is online
    loop Every 60 s (the maker's choice, at most 180 s)
        M->>MN: Publish signed MakerOnline (directions, swap endpoint)
        MN->>P: Broadcast (GossipSub)
        P->>TN: Check and forward
    end
    M->>MN: MakerOffline when leaving
    MN->>P: Broadcast
    P->>TN: Forward, every node drops the maker

    Note over TN,T: Part 2: the taker follows who is online
    T->>TN: Read the online makers (optionally for one direction)
    TN-->>T: Every online maker
    loop While running
        TN-->>T: Events: maker online, updated or offline
    end
    T->>M: Ask for a quote and swap, directly at the maker's swap endpoint
```

## Install

[GitHub releases](https://github.com/thesheepcat/p2p-market-discovery/releases) carry Debian packages (`.deb`) of the daemon and of [p2p-market-announcer](p2p-market-announcer/README.md), and a tarball with both binaries, for Linux amd64 and arm64 (Ubuntu 22.04+, Debian 12+):

```sh
sudo apt install ./p2p-market-discovery_<version>-1_amd64.deb   # example config in /usr/share/doc/p2p-market-discovery/
```

To publish a release, bump `version` in `[workspace.package]` of `Cargo.toml` and add its section to [CHANGELOG.md](CHANGELOG.md): once the push to `main` passes CI, the pipeline builds the packages and publishes the release `v<version>` with its notes.

## Build

You need Rust 1.88 or later and `protoc` (`apt install protobuf-compiler`).

```sh
cargo build --release           # the daemon: target/release/p2p-market-discovery
```

## Run

```sh
cp node.example.toml node.toml   # edit network_mode and bootstrap peers
./target/release/p2p-market-discovery --config node.toml
```

### Bootstrap nodes

List as many bootstrap nodes as you like in `[bootstrap] peers`; a joining node tries them in random order. A node that mainly serves newcomers can run as a dedicated bootstrap node:

```toml
network_mode   = "clearnet"
bootstrap_node = true          # joins no topic, hands out peer addresses, hangs up after 10 s (30 s on Tor)

[clearnet]
listen         = ["0.0.0.0:4002"]
public_address = "/ip4/203.0.113.10/tcp/4002"

[bootstrap]
peers = ["/ip4/203.0.113.11/tcp/4002/p2p/12D3KooW..."]   # the other bootstrap nodes
# session_secs = 10
# max_sessions = 256
```

It never fills up, so joining nodes are not turned away.

### Tor mode

Tor runs outside the node. In `torrc`:

```
SocksPort 9050
HiddenServiceDir /var/lib/tor/p2pnode/
HiddenServicePort 4001 127.0.0.1:4001
```

Then set `network_mode = "tor"` and fill in `[tor] onion_address` from `HiddenServiceDir/hostname`. The node refuses to start if the SOCKS proxy is unreachable or the configuration would allow a clearnet connection.

### List of online makers

Every node keeps the makers that are currently online in memory, so it can check new messages (sequence, offline announcements, limits) and answer a taker at once. Nothing is written to disk: after a restart, the list refills from the makers' next announcements. Each maker has one entry, and each announcement replaces the previous one. A maker leaves the list when it announces `MakerOffline` or when its announcement expires. The limits are in `[makers]`:

```toml
[makers]
max_makers             = 50000           # online makers kept
full_store_policy      = "newest_first"  # or "first_come"
max_ttl_secs           = 180             # longest announcement lifetime
rate_limit_burst       = 3               # messages per maker in a burst,
rate_limit_period_secs = 10              # then one every 10 s
```

When the list is full and a maker it does not hold yet announces itself:

- **`newest_first`** (default): the new announcement is stored if it was created (signed `created_at_ms`) after the oldest stored one, and that oldest maker is evicted. Takers get a `maker_offline` event with reason `EVICTED`, and the evicted maker's next announcement competes again.
- **`first_come`**: the new announcement is ignored until a slot frees up through an offline announcement or an expiry.

## Tests

Unit tests sit next to the code in `crates/discovery-node`. Integration tests in `testing/integration` start a few nodes inside the test process (up to 20) and check propagation, expiry, offline announcements, misbehaving peers, Tor mode with a fake SOCKS5 proxy, the bootstrap node and both daemon APIs. Together they take under a minute.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The fuzz targets in `testing/fuzz` (message decoding and validation) need a nightly toolchain and `cargo install cargo-fuzz`:

```sh
cargo +nightly fuzz run --fuzz-dir testing/fuzz decode_envelope -- -max_total_time=120   # from the repository root
```

## Extended tests

Two test networks run many real `p2p-market-discovery` daemons at once.

| | Testbed | Tor network test |
| --- | --- | --- |
| Folder | [testing/testbed](testing/testbed/README.md) | [testing/tor-network](testing/tor-network/README.md) |
| Transport | clearnet, optionally with Tor-like or WAN-like latency | the public Tor network: every node has its own `tor` and hidden service |
| Nodes | 10 to 100+, native processes or Docker containers | as many as the machine's CPU allows (70 on 6 cores) |
| Makers and takers | simulated by `discovery-testbed` | the Python gRPC examples, unchanged |
| Checks | scripted scenarios, each against a target | a monitor that keeps checking that every maker reaches every node and every taker, with the directions it announced |

### Testbed

`testing/testbed` runs scenarios such as propagation, expiry, offline, fresh taker, load, churn, adversary, rotation and mass join, and checks each result against a target. See [testing/testbed/README.md](testing/testbed/README.md) for every option and scenario.

```sh
cargo build --release -p p2p-market-discovery -p discovery-testbed
T=./target/release/discovery-testbed

# Native processes, no Docker needed
$T generate --backend native --nodes 100
$T up && $T suite --quick && $T down

# Docker Compose with Tor-like latency, plus Prometheus and Grafana
$T generate --nodes 100 --netem tor
$T build && $T up --monitoring && $T suite && $T down
```

### Tor network test

`testing/tor-network` runs one container per node, each with its own `tor` and its own daemon in Tor mode, joined through seed nodes. Makers (`maker_grpc.py`) and takers (`taker_grpc.py`) from [satkas-integration/examples](satkas-integration/examples/) run in their own containers, each attached to one node. Each maker announces its own set of swap directions. Every 30 s a monitor reports whether makers keep announcing, whether every node lists every maker at its latest announcement with exactly the directions it announced, how long announcements take to propagate, and whether every taker receives every maker's updates. It also counts the offline events takers receive. Tor's bootstrap is CPU-heavy, so nodes start in batches. See [testing/tor-network/README.md](testing/tor-network/README.md).

```sh
cd testing/tor-network
python3 generate.py --nodes 70 --makers 15 --takers 10
PUID=$(id -u) PGID=$(id -g) docker compose build

# Nodes first (batches of 10, 60 s apart), then makers and takers once every node is up
PUID=$(id -u) PGID=$(id -g) docker compose up -d $(docker compose config --services | grep -E '^(node-|monitor)')
PUID=$(id -u) PGID=$(id -g) docker compose up -d $(docker compose config --services | grep -E '^(maker|taker)-')

docker compose logs -f monitor
docker compose down -v
```

## satkas integration

A satkas maker or taker talks to its local daemon through one of two APIs: gRPC on the Unix socket `<data_dir>/node.sock`, or JSON-RPC 2.0 over WebSocket and HTTP on `127.0.0.1:9470` (enable it with `[jsonrpc] enabled = true`). Both authenticate with the cookie in `<data_dir>/.cookie` (unless `[api] require_cookie = false`, for local testing). Makers sign their announcements themselves, so their keys never reach the daemon.

| | gRPC | JSON-RPC |
| --- | --- | --- |
| Maker | `PublishSigned` (a signed `MakerOnline` or `MakerOffline`) | `publishSigned` |
| Taker | `OnlineMakers`, `Events` (optional direction filter) | `onlineMakers`, `subscribeEvents` |
| Both | `Status`, `ContactAddresses`, `Metrics` | `status`, `contactAddresses`, `metrics` |

[satkas-integration/SATKAS_INTEGRATION.md](satkas-integration/SATKAS_INTEGRATION.md) is the full reference: both APIs for makers and takers, the message format and its rules, signing, errors, and standalone Python and TypeScript examples for every combination in [satkas-integration/examples](satkas-integration/examples/).

## Standalone maker: p2p-market-announcer

A maker that should not touch the peer-to-peer network at all can leave announcing to [p2p-market-announcer](p2p-market-announcer/README.md), a separate daemon in this repo. It holds the maker key and a static description of the maker (satkas swap types, swap endpoint, features), publishes a fresh `MakerOnline` every minute through a `p2p-market-discovery` daemon's JSON-RPC API, and announces the maker offline when it stops. The maker's swap daemon then only has to be reachable at its `swap_endpoint`.

```sh
cargo build --release -p p2p-market-announcer
./target/release/p2p-market-announcer --config announcer.toml check   # then run without `check`
```

## Metrics

Set `[metrics] enabled = true` to serve Prometheus/OpenMetrics text on `127.0.0.1:9464`. It includes libp2p metrics plus `market_discovery_validation_total{outcome,step}`, `market_discovery_online_makers`, `market_discovery_maker_events_total{kind}` (online, updated, offline_announced, expired, evicted), `market_discovery_connected_peers`, `libp2p_bandwidth_bytes_total{direction}` and `process_resident_memory_bytes`.

## To be implemented

These optional parts of the specification are not built yet. Their config sections are accepted, but enabling them stops the node from starting.

- **Snapshot protocol (M6):** a node that has just connected does not download the current list of online makers from its peers. It fills its list from the makers' next announcements, within about 60 to 90 seconds. Config: `[snapshot]`.
- **Proof of trust / anti-spam (M7):** maker keys cost nothing to create, so nothing stops one party from announcing many makers. The `trust_proofs` field is reserved for this, but no scheme is defined or checked yet. Config: `[anti_spam]`, where only `kind = "none"` is accepted.

## License

[MIT](LICENSE)
