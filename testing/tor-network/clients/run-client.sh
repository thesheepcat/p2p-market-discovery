#!/bin/sh
# Runs one example client against the node whose data directory is mounted at /data, once that
# node is up, and appends its output to /logs/<CLIENT_NAME>.log for the monitor.
#   run-client.sh maker | taker      (maker: MAKER_DIRECTIONS="KAS:BTC BTC:KAS ...")
set -eu
NAME=${CLIENT_NAME:?CLIENT_NAME is required}
LOG=/logs/$NAME.log

until [ -S /data/node.sock ] && [ -s /data/.cookie ] && [ -s /data/onion ]; do sleep 2; done
echo "=== $(date -u +%FT%TZ) $NAME started on $(cat /data/onion)" >> "$LOG"

case "$1" in
    # The maker advertises its node's onion address as its swap endpoint (a Tor-mode node accepts
    # only onion endpoints) and the swap directions in MAKER_DIRECTIONS (e.g. "KAS:BTC BTC:KAS").
    maker)
        set -- python -u maker_grpc.py --data-dir /data --swap-endpoint "http://$(cat /data/onion):8080"
        for d in ${MAKER_DIRECTIONS:-KAS:BTC BTC:KAS}; do set -- "$@" --direction "$d"; done ;;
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
