# p2p-offers

A peer-to-peer node that propagates signed market-maker offer books over Tor onion services or clearnet TCP. Makers publish their price ladders, and takers build a continuously updated local order book from them, with no central server.

## How the network works

A satkas maker and a satkas taker each talk to their own local node through the daemon API. The nodes form the peer-to-peer network: they find each other through bootstrap nodes and Kademlia, and relay offer books over GossipSub, one topic per market (`offers/v1/KAS-BTC`). Every node checks every message before it stores or forwards it, so a bad message stops at the first honest node and its sender loses score.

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
    N->>P: Join the market topic (GossipSub)
    loop While running
        N->>P: Ping, discover new peers, rotate one outbound peer every ~45 min
    end
```

### 2. Sharing and receiving offers

```mermaid
sequenceDiagram
    autonumber
    participant M as satkas maker
    participant MN as Maker's node
    participant P as Other nodes
    participant TN as Taker's node
    participant T as satkas taker

    Note over M,TN: Part 1: the maker shares its offers
    loop Every 60 s and on price changes
        M->>MN: Publish signed offer book
        MN->>P: Broadcast (GossipSub)
        P->>TN: Check and forward
    end
    M->>MN: Cancel when leaving (like satkas server_goodbye)
    MN->>P: Broadcast cancel
    P->>TN: Forward, every node removes the book

    Note over TN,T: Part 2: the taker receives the offers
    T->>TN: Subscribe and read current offers
    TN-->>T: All live offer books
    loop While running
        TN-->>T: Events: book added, updated or removed
    end
```

## Build

You need Rust 1.88 or later and `protoc` (`apt install protobuf-compiler`).

```sh
cargo build --release           # the daemon: target/release/p2p-offers
```

## Run

```sh
cp node.example.toml node.toml   # edit network_mode, bootstrap peers and markets
./target/release/p2p-offers --config node.toml
```

### Bootstrap nodes

List as many bootstrap nodes as you like in `[bootstrap] peers`; a joining node tries them in random order. A node that mainly serves newcomers can run as a dedicated bootstrap node:

```toml
network_mode   = "clearnet"
bootstrap_node = true          # joins no market, hands out peer addresses, hangs up after 10 s (30 s on Tor)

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

### Offer book

Every node keeps the live offers of its markets in memory, so it can check new messages (sequence, cancels, limits) and answer a taker at once. Nothing is written to disk: after a restart the book refills from the makers' next refreshes. Each maker has one book per market; a refresh replaces it. The limits are in `[offers]`:

```toml
[offers]
max_books_per_maker = 8               # one per market, up to 8 markets per maker key
max_book_entries    = 50000           # books kept in total
full_book_policy    = "newest_first"  # or "first_come"
```

When the book is full and a maker it does not hold yet publishes:

- **`newest_first`** (default): the new book is stored if it was created (signed `created_at_ms`) after the oldest stored book, which is evicted. Takers get a `BookRemoved` event with reason `EVICTED`. The evicted maker's next refresh competes again.
- **`first_come`**: the new book is ignored until a slot frees up through a cancel or expiry.


## Tests

Unit tests sit next to the code in `crates/offer-node`. Integration tests in `testing/integration` start a few nodes inside the test process (up to 20) and check propagation, expiry, cancels, misbehaving peers, Tor mode with a fake SOCKS5 proxy, the bootstrap node and both daemon APIs. Together they take under a minute.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The fuzz targets in `testing/fuzz` (message decoding and validation) need a nightly toolchain and `cargo install cargo-fuzz`:

```sh
cd testing/fuzz && cargo fuzz run decode_envelope -- -max_total_time=120
```

## Extended tests

Two test networks run many real `p2p-offers` daemons at once.

| | Testbed | Tor network test |
| --- | --- | --- |
| Folder | [testing/testbed](testing/testbed/README.md) | [testing/tor-network](testing/tor-network/README.md) |
| Transport | clearnet, optionally with Tor-like or WAN-like latency | the public Tor network: every node has its own `tor` and hidden service |
| Nodes | 10 to 100+, native processes or Docker containers | as many as the machine's CPU allows (70 on 6 cores) |
| Makers and takers | simulated by `offer-testbed` | the Python gRPC examples, unchanged |
| Checks | scripted scenarios, each against a target | a monitor that keeps checking books reach every node and every taker |

### Testbed

`testing/testbed` runs scenarios such as propagation, expiry, cancel, fresh taker, load, churn, adversary, rotation and mass join, and checks each result against a target. See [testing/testbed/README.md](testing/testbed/README.md) for every option and scenario.

```sh
cargo build --release -p p2p-offers -p offer-testbed
T=./target/release/offer-testbed

# Native processes, no Docker needed
$T generate --backend native --nodes 100
$T up && $T suite --quick && $T down

# Docker Compose with Tor-like latency, plus Prometheus and Grafana
$T generate --nodes 100 --netem tor
$T build && $T up --monitoring && $T suite && $T down
```

### Tor network test

`testing/tor-network` runs one container per node, each with its own `tor` and its own daemon in Tor mode, joined through seed nodes. Makers (`maker_grpc.py`) and takers (`taker_grpc.py`) from [satkas-integration/examples](satkas-integration/examples/) run in their own containers, each attached to one node. Every 30 s a monitor reports whether makers keep publishing, every node holds every maker's latest book, how long books take to propagate, and whether every taker receives every maker's updates. Tor's bootstrap is CPU-heavy, so nodes start in batches. See [testing/tor-network/README.md](testing/tor-network/README.md).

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

A satkas maker or taker talks to its local daemon through one of two APIs: gRPC on the Unix socket `<data_dir>/node.sock`, or JSON-RPC 2.0 over WebSocket and HTTP on `127.0.0.1:9470` (enable it with `[jsonrpc] enabled = true`). Both authenticate with the cookie in `<data_dir>/.cookie`. Makers sign their books themselves, so their keys never reach the daemon.

[satkas-integration/SATKAS_INTEGRATION.md](satkas-integration/SATKAS_INTEGRATION.md) is the full reference: both APIs for makers and takers, the offer format and its rules, signing, errors, and standalone Python and TypeScript examples for every combination in [satkas-integration/examples](satkas-integration/examples/).

## Metrics

Set `[metrics] enabled = true` to serve Prometheus/OpenMetrics text on `127.0.0.1:9464`. It includes libp2p metrics plus `offer_node_validation_total{outcome,step}`, `offer_node_book_entries`, `offer_node_book_events_total{kind}` (added, updated, cancelled, expired, evicted), `offer_node_connected_peers`, `libp2p_bandwidth_bytes_total{direction}` and `process_resident_memory_bytes`.

## To be implemented

These optional parts of the specification are not built yet. Their config sections are accepted, but enabling them stops the node from starting.

- **Snapshot protocol (M6):** a node that has just connected does not download the current book from its peers. It fills its book from the makers' next refreshes, within about 60 to 90 seconds. Config: `[snapshot]`.
- **Anti-spam proof of work (M7):** maker keys cost nothing to create, so nothing stops one party from publishing books under many keys. Config: `[anti_spam]`, where only `kind = "none"` is accepted.
