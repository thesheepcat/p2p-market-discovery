#!/bin/bash
# One p2p-market-announcer maker of the Tor network test. Runs in the network namespace of its node
# (docker compose `network_mode: service:node-<n>`), so it reaches the node's JSON-RPC API on
# 127.0.0.1:9470 as it would on the node's host. Its output, timestamped, goes to
# /logs/<CLIENT_NAME>.log for the monitor.
#
# Mounts:
#   /data   the node's data directory (cookie, onion address, node.log)
#   /maker  this maker's folder, written by generate.py: announcer.toml (no key; ONION and PEER_ID
#           stand for the node's onion label and peer id) and, after the first start, key.env
# Env:
#   CLIENT_NAME  maker-<i> (required)
#   KEY_TYPE     secp256k1 or ed25519: type of the key made on the first start
set -euo pipefail
NAME=${CLIENT_NAME:?CLIENT_NAME is required}
LOG=/logs/$NAME.log

until [ -s /data/.cookie ] && [ -s /data/onion ] && grep -q "node started" /data/node.log 2>/dev/null; do sleep 2; done
ONION=$(cat /data/onion)
PEER_ID=$(grep -m1 "node started" /data/node.log | grep -o '12D3KooW[1-9A-HJ-NP-Za-km-z]*')

# The maker key: made once, kept in /maker/key.env (mode 600), handed over in the environment.
if [ ! -s /maker/key.env ]; then
    umask 077
    p2p-market-announcer generate-key --key-type "${KEY_TYPE:-secp256k1}" \
        | sed -n 's/^key_type *= *"\(.*\)"$/KEY_TYPE=\1/p; s/^secret_key_hex *= *"\(.*\)"$/SECRET_KEY_HEX=\1/p' > /maker/key.env.tmp
    mv /maker/key.env.tmp /maker/key.env
fi
# shellcheck disable=SC1091
. /maker/key.env
export P2P_MARKET_ANNOUNCER__MAKER__KEY_TYPE=$KEY_TYPE
export P2P_MARKET_ANNOUNCER__MAKER__SECRET_KEY_HEX=$SECRET_KEY_HEX

sed -e "s/ONION/${ONION%.onion}/g" -e "s/PEER_ID/$PEER_ID/g" /maker/announcer.toml > /tmp/announcer.toml
echo "=== $(date -u +%FT%TZ) $NAME started on $ONION" >> "$LOG"

# On `docker compose stop`, tini sends SIGTERM to the whole process group
# (TINI_KILL_PROCESS_GROUP=1): the shell parts of the pipeline ignore it, the announcer announces
# the maker offline and exits, which ends the pipeline.
trap '' TERM INT
p2p-market-announcer --config /tmp/announcer.toml 2>&1 | while IFS= read -r line; do
    printf '%s %s\n' "$(date -u +%FT%T.%3NZ)" "$line"
done | tee -a "$LOG"
