# Tor network test

A network of `p2p-offers` nodes on the public Tor network, with makers and takers built from the unchanged Python gRPC examples in [satkas-integration/examples/python](../../satkas-integration/examples/python), and a monitor that checks offers keep moving.

- **Nodes:** one container per node, each with its own `tor` (SOCKS proxy and hidden service) and its own `p2p-offers` daemon in Tor mode. The first `--seeds` nodes are seeds; every other node bootstraps from two of them.
- **Makers:** `maker_grpc.py`, each on its own node, advertising its node's onion address as its swap endpoint and refreshing its book every 60 s.
- **Takers:** `taker_grpc.py`, each on its own node, logging every book it receives.
- **Monitor:** every 30 s it reads every node's book over gRPC and the maker and taker logs.

## Run

From this folder:

```sh
python3 generate.py --nodes 70 --makers 15 --takers 10   # writes docker-compose.yml and runs/
PUID=$(id -u) PGID=$(id -g) docker compose build

# 1. Nodes and monitor. Nodes start in batches of 10, 60 s apart.
PUID=$(id -u) PGID=$(id -g) docker compose up -d $(docker compose config --services | grep -E '^(node-|monitor)')

# 2. Once every node is up (`ls runs/node-*/node.sock | wc -l`), the makers and takers.
PUID=$(id -u) PGID=$(id -g) docker compose up -d $(docker compose config --services | grep -E '^(maker|taker)-')

docker compose logs -f monitor
docker compose down -v
```

`docker compose up -d` without service names starts everything at once; makers and takers then wait for their node and start as soon as it is up.

`generate.py` options: `--nodes` (100), `--seeds` (8), `--makers` (15), `--takers` (10), `--market` (KAS-BTC), `--batch-size` (10, 0 for all at once), `--batch-interval` (60 s), and `--jsonrpc-node`, `--jsonrpc-port` (9470), `--allowed-origin`, `--no-cookie` (next section).

## Connecting a local app to a node

A browser or Electron app on this machine can follow the book through one node's JSON-RPC API, for example a taker's node, as a real satkas taker would. `generate.py` prints which nodes run takers:

```sh
python3 generate.py --nodes 70 --makers 15 --takers 10 \
    --jsonrpc-node 12 --allowed-origin app://taker --no-cookie
# wrote docker-compose.yml: ... 10 takers on nodes 12 19 24 ..., JSON-RPC of node 12 on ws://127.0.0.1:9470
```

- `--jsonrpc-node <n>` enables JSON-RPC on node `n` and publishes it on `ws://127.0.0.1:<--jsonrpc-port>`, on this machine's loopback only. The node itself listens on its container's loopback, as the daemon requires; `socat` in the container forwards to it.
- `--allowed-origin <origin>` (required, repeatable) is the exact origin of the page that connects, scheme, host and port with no trailing slash: `window.location.origin` in the page, for example `http://localhost:5173` or `app://taker`. Other browser origins get HTTP 403. `file://` pages cannot be allowed: load the page from a dev server or a custom protocol instead.
- `--no-cookie` sets `[api] require_cookie = false` on that node: no cookie and no `?token=` needed, on gRPC and JSON-RPC alike. For local testing only. Without it, read the cookie from `runs/node-<n>/.cookie` (it changes when the node restarts) and connect to `ws://127.0.0.1:9470/?token=<cookie>`.

The node answers as soon as it is up, before every batch has started; it sees offers once the makers run. To check it from the host:

```sh
curl -s -H "Origin: app://taker" -H "Content-Type: application/json" \
    -d '{"jsonrpc":"2.0","id":1,"method":"status","params":{}}' http://127.0.0.1:9470
```

The app then subscribes with `subscribeEvents` `{"market":"KAS-BTC"}` and reads the book with `offers` `{"market":"KAS-BTC"}`; see [SATKAS_INTEGRATION.md](../../satkas-integration/SATKAS_INTEGRATION.md).

## Reading the monitor

```
2026-12-12T20:15:29Z NOT OK  nodes 70/80 up (peers min 0 avg 24.9), 60 fresh, 60 at latest seq | makers 11/15 publishing, 11 live books (+2 not yet propagated) | propagation p50 0.5s p95 0.8s max 1.3s | takers 7/9 up to date, 194 updates
```

- **nodes:** nodes answering their API and their peer counts. *Fresh*: the node holds every live maker's book, created within the last 90 s. *At latest seq*: it holds every live maker's newest version.
- **makers:** makers whose last publish succeeded within 90 s, and books held by at least two nodes. A maker's first publish, made before its node has peers, stays on its own node until the next refresh; the monitor shows it as *not yet propagated*.
- **propagation:** time from a book's creation to its arrival on each node that holds the newest version.
- **takers:** takers that received an update from every live maker within the last 90 s, and updates received in total.

`OK` means every node is up and fresh, every maker publishes and every taker is up to date. Lines below a report name what is behind. The last report is also in `runs/clients/status.json`, and each client's output, timestamped, in `runs/clients/<name>.log`.

## Resources

Each node uses about 27 MB of memory. Tor is what uses the CPU: each tor's bootstrap takes about 20 s of heavy work, and every connection between two nodes is a Tor circuit to an onion service. On a 6-core machine with 7 GB of memory, 70 nodes with 15 makers and 10 takers ran at 43 % CPU on average once settled (21 to 93 %), with 1.8 GB of memory still free. While the batches start, each batch's bootstrap adds a spike of 30 to 40 points for about 20 s on top of the nodes already running, so the ramp is the most demanding phase. With 80 nodes, the last batches saturated that machine. Lower `--nodes`, or raise `--batch-interval`, if yours saturates.

## Details

- Tor's state, the hidden-service key included, stays inside the container: a recreated container gets a new onion address. `node.key`, and so the peer id, persists in `runs/node-<n>`.
- A node starts once one of its seeds is known and waits at most 60 s more for the other (`SEED_WAIT`). A tor that has not joined the network within 180 s is restarted (`TOR_BOOTSTRAP_TIMEOUT`).
- Each node's data directory (`node.toml`, `node.key`, `node.log`, `node.sock`, `.cookie`, `onion`) is mounted at `runs/node-<n>`, so the example clients can also run from the host with `--data-dir testing/tor-network/runs/node-<n>`.
