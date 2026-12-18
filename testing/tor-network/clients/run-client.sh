#!/bin/sh
# Runs one example client against the node whose data directory is mounted at /data, once that
# node is up, and appends its output to /logs/<CLIENT_NAME>.log for the monitor.
#   run-client.sh maker | taker      (maker: MAKER_SWAP_TYPES="kas2btc btc2kas ...")
set -eu
NAME=${CLIENT_NAME:?CLIENT_NAME is required}
LOG=/logs/$NAME.log

until [ -S /data/node.sock ] && [ -s /data/.cookie ] && [ -s /data/onion ]; do sleep 2; done
echo "=== $(date -u +%FT%TZ) $NAME started on $(cat /data/onion)" >> "$LOG"

case "$1" in
    # The maker advertises its node's bare onion host as its swap endpoint, as a satkas maker does
    # (a Tor-mode node accepts only onion endpoints, a satkas taker reaches them on port 80), and the
    # satkas swap types in MAKER_SWAP_TYPES (e.g. "kas2btc btc2kas").
    maker)
        set -- python -u maker_grpc.py --data-dir /data --swap-endpoint "$(cat /data/onion)"
        for t in ${MAKER_SWAP_TYPES:-kas2btc btc2kas}; do set -- "$@" --swap-type "$t"; done ;;
    taker) set -- python -u taker_grpc.py --data-dir /data ;;
    *) echo "usage: run-client.sh maker|taker" >&2; exit 2 ;;
esac
# On `docker compose stop`, tini sends SIGTERM to the whole process group
# (TINI_KILL_PROCESS_GROUP=1): the shell parts of the pipeline ignore it, the client handles it
# (a maker announces MakerOffline) and exits, which ends the pipeline.
trap '' TERM INT
# Each line gets a timestamp, so the monitor can tell when an update arrived.
"$@" 2>&1 | while IFS= read -r line; do
    printf '%s %s\n' "$(date -u +%FT%T.%3NZ)" "$line"
done | tee -a "$LOG"
