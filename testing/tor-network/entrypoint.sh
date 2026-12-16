#!/bin/bash
# One Tor-mode node: starts this container's tor (SOCKS proxy and hidden service), waits until it
# has joined the Tor network, writes node.toml and runs p2p-market-discovery as the host user (PUID/PGID), so
# the API socket and cookie in the mounted /data are reachable from the host and the client
# containers.
#
# Env:
#   NODE_NAME       this node's name (required)
#   START_DELAY     seconds to wait before starting tor (batched start; default 0)
#   SEED=1          publish this node's full multiaddr in /shared/<NODE_NAME>.addr
#   BOOTSTRAP_FROM  space-separated names of the seeds to bootstrap from (waits for one, then at
#                   most SEED_WAIT seconds, default 60, for the others)
#   TOR_BOOTSTRAP_TIMEOUT  seconds before a stalled tor is restarted (default 180)
#   MIN_PEERS, MIN_OUTBOUND, MAX_ESTABLISHED_INCOMING   connection limits (node defaults if unset)
#   JSONRPC_ALLOWED_ORIGINS  space-separated browser origins: enables the JSON-RPC API on the
#                   container's loopback (127.0.0.1:9470, as the node requires) and forwards
#                   container port 9471 to it, for a browser on the host (see generate.py
#                   --jsonrpc-node)
#   JSONRPC=1       enables the JSON-RPC API on the container's loopback (127.0.0.1:9470) only,
#                   for a p2p-market-announcer maker sharing this container's network namespace
#   NO_COOKIE=1     api.require_cookie = false: the APIs accept requests without the cookie
#   LOG_LEVEL       default info
#   PUID, PGID      host user the node runs as
set -euo pipefail

NAME=${NODE_NAME:?NODE_NAME is required}
TOR_DIR=/var/lib/tor
HS_DIR=$TOR_DIR/p2pnode
SHARED=/shared
OWNER="${PUID:-0}:${PGID:-${PUID:-0}}"

log() { echo "[$NAME] $*" >&2; }

# Batched start: tor's bootstrap (directory download and parsing, first circuits) is CPU-heavy, so
# nodes start in batches instead of all at once.
if [ "${START_DELAY:-0}" -gt 0 ]; then
    log "starting in ${START_DELAY}s (batched start)"
    sleep "$START_DELAY"
fi

# Leftovers of an earlier run would let clients connect before this node is up.
rm -f /data/.cookie /data/node.sock /data/onion
# A seed's address from an earlier run is stale (its onion address is new). Other nodes read seed
# addresses only after their own tor has joined the network, seconds later.
[ "${SEED:-0}" = "1" ] && rm -f "$SHARED/$NAME.addr"

# ---- tor ----------------------------------------------------------------------------------------
# Tor's state, the hidden-service key included, stays inside the container: a recreated container
# gets a new onion address.
mkdir -p "$HS_DIR" "$TOR_DIR/state"
chown -R debian-tor:debian-tor "$TOR_DIR"
chmod 700 "$HS_DIR" "$TOR_DIR/state"
cat > /etc/tor/torrc <<TORRC
DataDirectory $TOR_DIR/state
SocksPort 127.0.0.1:9050
HiddenServiceDir $HS_DIR
HiddenServicePort 4001 127.0.0.1:4001
Log notice stdout
TORRC

start_tor() {
    : > "$TOR_DIR/tor.log"
    tor -f /etc/tor/torrc --User debian-tor > >(sed -u "s/^/[$NAME tor] /" | tee -a "$TOR_DIR/tor.log") 2>&1 &
    TOR_PID=$!
}
start_tor

until [ -s "$HS_DIR/hostname" ]; do sleep 1; done
ONION=$(cat "$HS_DIR/hostname")
log "onion address: $ONION"

# Tor now and then stalls while loading relay descriptors; restart it (same state, same onion
# address) if it has not joined the network within TOR_BOOTSTRAP_TIMEOUT seconds.
TOR_TIMEOUT=${TOR_BOOTSTRAP_TIMEOUT:-180}
started=$SECONDS
until grep -q "Bootstrapped 100%" "$TOR_DIR/tor.log"; do
    kill -0 $TOR_PID 2>/dev/null || { log "tor exited"; exit 1; }
    if [ $((SECONDS - started)) -ge "$TOR_TIMEOUT" ]; then
        log "tor has not joined the network after ${TOR_TIMEOUT}s, restarting it"
        kill $TOR_PID 2>/dev/null; wait $TOR_PID 2>/dev/null || true
        start_tor
        started=$SECONDS
    fi
    sleep 2
done
log "tor joined the network"

# ---- bootstrap peers ----------------------------------------------------------------------------
# Start as soon as one seed is known; wait at most SEED_WAIT seconds more for the others, so one
# seed that is late or down does not hold back every node that bootstraps from it.
SEEDS=()
for seed in ${BOOTSTRAP_FROM:-}; do [ "$seed" != "$NAME" ] && SEEDS+=("$seed"); done
if [ ${#SEEDS[@]} -gt 0 ]; then
    log "waiting for a seed address: ${SEEDS[*]}"
    first_seen=""
    while :; do
        found=0
        for seed in "${SEEDS[@]}"; do [ -s "$SHARED/$seed.addr" ] && found=$((found + 1)); done
        [ "$found" -eq ${#SEEDS[@]} ] && break
        if [ "$found" -gt 0 ]; then
            first_seen=${first_seen:-$SECONDS}
            [ $((SECONDS - first_seen)) -ge "${SEED_WAIT:-60}" ] && break
        fi
        sleep 2
    done
fi
PEERS=""
for seed in "${SEEDS[@]}"; do
    file="$SHARED/$seed.addr"
    if [ -s "$file" ]; then
        PEERS="$PEERS${PEERS:+, }\"$(cat "$file")\""
        log "bootstrap peer $seed: $(cat "$file")"
    else
        log "seed $seed not available, starting without it"
    fi
done

# ---- node ---------------------------------------------------------------------------------------
{
    echo "network_mode = \"tor\""
    echo "data_dir     = \"/data\""
    echo
    echo "[tor]"
    echo "socks_proxy   = \"127.0.0.1:9050\""
    echo "onion_address = \"$ONION:4001\""
    echo "onion_listen  = \"127.0.0.1:4001\""
    echo
    echo "[bootstrap]"
    echo "peers = [$PEERS]"
    echo
    echo "[connections]"
    [ -n "${MIN_PEERS:-}" ] && echo "min_peers = $MIN_PEERS"
    [ -n "${MIN_OUTBOUND:-}" ] && echo "min_outbound = $MIN_OUTBOUND"
    [ -n "${MAX_ESTABLISHED_INCOMING:-}" ] && echo "max_established_incoming = $MAX_ESTABLISHED_INCOMING"
    echo
    echo "[log]"
    echo "level = \"${LOG_LEVEL:-info}\""
    if [ "${NO_COOKIE:-0}" = "1" ]; then
        echo
        echo "[api]"
        echo "require_cookie = false"
    fi
    if [ -n "${JSONRPC_ALLOWED_ORIGINS:-}" ] || [ "${JSONRPC:-0}" = "1" ]; then
        echo
        echo "[jsonrpc]"
        echo "enabled = true"
        echo "listen = \"127.0.0.1:9470\""
        if [ -n "${JSONRPC_ALLOWED_ORIGINS:-}" ]; then
            printf 'allowed_origins = [%s]\n' "$(printf '"%s", ' $JSONRPC_ALLOWED_ORIGINS | sed 's/, $//')"
        else
            echo "allowed_origins = []"
        fi
    fi
} > /data/node.toml
: > /data/node.log
chown "$OWNER" /data /data/node.toml /data/node.log

RUN=(p2p-market-discovery --config /data/node.toml)
if [ -n "${PUID:-}" ]; then
    RUN=(setpriv --reuid="$PUID" --regid="${PGID:-$PUID}" --clear-groups --inh-caps=-all -- "${RUN[@]}")
fi
"${RUN[@]}" > >(tee -a /data/node.log) 2>&1 &
NODE_PID=$!

trap 'kill -TERM $NODE_PID $TOR_PID 2>/dev/null; wait $NODE_PID; exit 0' TERM INT

until PEER_ID=$(grep -m1 "node started" /data/node.log | grep -o '12D3KooW[1-9A-HJ-NP-Za-km-z]*'); do
    kill -0 $NODE_PID 2>/dev/null || { log "node exited"; exit 1; }
    sleep 1
done

if [ -n "${JSONRPC_ALLOWED_ORIGINS:-}" ]; then
    # The node accepts JSON-RPC only on loopback; forward the container's port 9471 to it, so a
    # port published on the host reaches it.
    socat TCP-LISTEN:9471,fork,reuseaddr TCP:127.0.0.1:9470 &
    log "JSON-RPC on container port 9471, allowed origins: $JSONRPC_ALLOWED_ORIGINS"
fi

# The node's onion address, for a maker on this node to advertise as its swap endpoint.
echo "$ONION" > /data/onion && chown "$OWNER" /data/onion

if [ "${SEED:-0}" = "1" ]; then
    ADDR="/onion3/${ONION%.onion}:4001/p2p/$PEER_ID"
    echo "$ADDR" > "$SHARED/$NAME.addr.tmp" && mv "$SHARED/$NAME.addr.tmp" "$SHARED/$NAME.addr"
    log "seed address published: $ADDR"
fi

wait -n $TOR_PID $NODE_PID
log "a process exited, stopping the container"
exit 1
