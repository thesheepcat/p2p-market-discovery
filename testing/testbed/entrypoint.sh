#!/bin/sh
# Applies the container's latency emulation (needs root and NET_ADMIN), then runs the command as
# the host user (PUID/PGID) so the API socket and cookie in the mounted data directory are
# reachable from the host.
set -eu

if [ -n "${NETEM_ARGS:-}" ]; then
    # shellcheck disable=SC2086 # NETEM_ARGS is a list of tc arguments
    tc qdisc replace dev eth0 root netem $NETEM_ARGS
    echo "netem on eth0: $NETEM_ARGS" >&2
fi

if [ "$(id -u)" = "0" ] && [ -n "${PUID:-}" ]; then
    exec setpriv --reuid="$PUID" --regid="${PGID:-$PUID}" --clear-groups --inh-caps=-all -- "$@"
fi
exec "$@"
