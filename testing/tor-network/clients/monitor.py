#!/usr/bin/env python3
"""Monitor of the Tor network test.

Every --interval seconds it checks the three things the test is about:

- makers: each maker container (the Python example, or a p2p-market-announcer with JSON logs)
  keeps announcing "I'm ONLINE" (its last `published online` line is recent) and its announcement is live on the network. A maker whose last line is `published offline`
  (stopped with `docker compose stop`) is not expected;
- nodes: every node lists every live maker, fresh (announced within --fresh-secs), at the maker's
  latest sequence and with exactly the swap directions the maker announced, read over each node's
  gRPC API (Status and OnlineMakers);
- takers: every taker received an update from every live maker within --fresh-secs, with the
  directions the maker announced, read from the taker logs (one timestamped line per update).

It also counts the "offline" events takers receive (stop a maker container to see one:
`docker compose stop maker-1` makes it announce MakerOffline).

It prints one summary line per round, the details of anything behind, and writes the last round
to <logs>/status.json.
"""
import argparse
import glob
import json
import os
import re
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import grpc

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import api_pb2  # noqa: E402
import api_pb2_grpc  # noqa: E402

LINE = re.compile(r"^(\S+) (.*)$")
TAKER_UPDATE = re.compile(r"^maker ([0-9a-f]{12})… at (\S+): (.*) \(\d+ makers\)$")
TAKER_OFFLINE = re.compile(r"^maker ([0-9a-f]{12})… offline \((\w+)\)")
MAKER_SERVING = re.compile(r"^maker ([0-9a-f]{12})… serving (.*)$")


def announcer_line(text: str):
    """A p2p-market-announcer log line (JSON) in the Python maker's terms: ("serving", prefix,
    directions), ("published online",), ("published offline",), ("publish online failed",), or
    None."""
    if not text.startswith("{"):
        return None
    try:
        fields = json.loads(text).get("fields", {})
    except ValueError:
        return None
    message = fields.get("message", "")
    if message == "starting" and "maker" in fields:
        return ("serving", fields["maker"].split(":", 1)[-1][:12], fields.get("directions", ""))
    if message in ("maker announced online", "maker announcement refreshed"):
        return ("published online",)
    if message == "maker announced offline":
        return ("published offline",)
    if message.startswith("announcing the maker online failed"):
        return ("publish online failed",)
    return None


def now_ms() -> int:
    return int(time.time() * 1000)


def parse_ts(ts: str) -> int:
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp() * 1000)


# ---- nodes --------------------------------------------------------------------------------------

def directions_text(announcement) -> str:
    return ", ".join(f"{d.from_asset}->{d.to_asset}" for d in announcement.directions)


def query_node(data_dir: str):
    """(connected peers, {maker hex: (sequence, created_at_ms, received_at_ms, directions)}), or
    None if down."""
    try:
        cookie_path = os.path.join(data_dir, ".cookie")
        auth = [("authorization", open(cookie_path).read().strip())] if os.path.exists(cookie_path) else []
        with grpc.insecure_channel(f"unix:{data_dir}/node.sock", options=[("grpc.default_authority", "localhost")]) as ch:
            stub = api_pb2_grpc.NodeStub(ch)
            status = stub.Status(api_pb2.Empty(), metadata=auth, timeout=10)
            online = stub.OnlineMakers(api_pb2.OnlineMakersRequest(), metadata=auth, timeout=10)
        makers = {m.maker_pubkey_hex: (m.announcement.sequence, m.announcement.created_at_ms, m.received_at_ms,
                                       directions_text(m.announcement)) for m in online.makers}
        return status.connected_peers, makers
    except (OSError, grpc.RpcError):
        return None


# ---- client logs --------------------------------------------------------------------------------

class LogTail:
    """Reads the lines appended to a log file since the last call."""

    def __init__(self, path: str):
        self.path, self.offset = path, 0

    def new_lines(self):
        try:
            with open(self.path, encoding="utf-8", errors="replace") as f:
                f.seek(self.offset)
                data = f.read()
                self.offset = f.tell()
        except OSError:
            return []
        out = []
        for raw in data.splitlines():
            m = LINE.match(raw)
            if m and not raw.startswith("==="):
                try:
                    out.append((parse_ts(m.group(1)), m.group(2)))
                except ValueError:
                    pass
        return out


class Makers:
    def __init__(self):
        self.tails, self.last_ok, self.ok, self.failed = {}, {}, {}, {}
        self.stopped = set()  # makers whose last announcement was "I'm OFFLINE" (docker compose stop)
        self.directions = {}  # maker prefix -> the directions it announces ("KAS->BTC, BTC->KAS")

    def update(self, logs_dir: str):
        for path in sorted(glob.glob(os.path.join(logs_dir, "maker-*.log"))):
            name = os.path.basename(path)[:-4]
            tail = self.tails.setdefault(name, LogTail(path))
            for ts, text in tail.new_lines():
                # A p2p-market-announcer maker logs JSON; translate it to the Python maker's lines.
                parsed = announcer_line(text)
                if parsed and parsed[0] == "serving":
                    self.directions[parsed[1]] = parsed[2]
                    continue
                if parsed:
                    text = parsed[0]
                m = MAKER_SERVING.match(text)
                if m:
                    self.directions[m.group(1)] = m.group(2)
                elif text == "published online":
                    self.stopped.discard(name)
                    self.last_ok[name] = ts
                    self.ok[name] = self.ok.get(name, 0) + 1
                elif text == "published offline":
                    self.stopped.add(name)
                elif text.startswith("publish online failed"):
                    self.failed[name] = self.failed.get(name, 0) + 1


class Takers:
    def __init__(self):
        self.tails, self.last = {}, {}  # last[taker][maker prefix] = ms of the last update received
        self.dirs = {}  # dirs[taker][maker prefix] = directions in the last update
        self.received = {}
        self.offline = {}  # reason -> offline events received, all takers

    def update(self, logs_dir: str):
        for path in sorted(glob.glob(os.path.join(logs_dir, "taker-*.log"))):
            name = os.path.basename(path)[:-4]
            tail = self.tails.setdefault(name, LogTail(path))
            seen = self.last.setdefault(name, {})
            dirs = self.dirs.setdefault(name, {})
            for ts, text in tail.new_lines():
                m = TAKER_UPDATE.match(text)
                if m:
                    seen[m.group(1)] = ts
                    dirs[m.group(1)] = m.group(3)
                    self.received[name] = self.received.get(name, 0) + 1
                    continue
                m = TAKER_OFFLINE.match(text)
                if m:
                    seen.pop(m.group(1), None)
                    self.offline[m.group(2)] = self.offline.get(m.group(2), 0) + 1


# ---- one round ----------------------------------------------------------------------------------

def pct(values, q):
    if not values:
        return 0
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))]


def round_report(args, pool, makers: Makers, takers: Takers):
    t = now_ms()
    fresh_ms = args.fresh_secs * 1000
    node_dirs = sorted(glob.glob(os.path.join(args.runs, "node-*")), key=lambda p: int(p.rsplit("-", 1)[1]))
    results = dict(zip(node_dirs, pool.map(query_node, node_dirs)))
    up = {os.path.basename(d): r for d, r in results.items() if r is not None}
    makers.update(args.logs)
    takers.update(args.logs)

    # The network's view of each maker: its latest sequence and when that version was created.
    latest, holders = {}, {}
    for _, listed in up.values():
        for maker, (seq, created, _, _) in listed.items():
            holders[maker] = holders.get(maker, 0) + 1
            if maker not in latest or seq > latest[maker][0]:
                latest[maker] = (seq, created)
    fresh = {m for m, (_, created) in latest.items() if t - created <= fresh_ms}
    # An announcement only its maker's node holds was never propagated: a maker announces as soon
    # as its node is up, before the node has peers, and its next refresh (60 s later) propagates it.
    local_only = {m for m in fresh if holders[m] < 2}
    live = fresh - local_only

    stale_nodes, behind_nodes, wrong_dirs_nodes, delays = [], [], [], []
    for name, (_, listed) in up.items():
        if any(m not in listed or t - listed[m][1] > fresh_ms for m in live):
            stale_nodes.append(name)
        if any(m not in listed or listed[m][0] < latest[m][0] for m in live):
            behind_nodes.append(name)
        # Directions as stored on the node must be exactly what the maker announced.
        if any(m in listed and m[:12] in makers.directions and listed[m][3] != makers.directions[m[:12]] for m in live):
            wrong_dirs_nodes.append(name)
        for m in live:
            if m in listed and listed[m][0] == latest[m][0]:
                delays.append(listed[m][2] - listed[m][1])
    makers_publishing = [n for n, ts in makers.last_ok.items() if t - ts <= fresh_ms and n not in makers.stopped]
    makers_silent = sorted(set(makers.tails) - set(makers_publishing) - makers.stopped)
    expected_makers = args.makers - len(makers.stopped)

    live_prefixes = {m[:12] for m in live}
    takers_missing, takers_wrong_dirs = {}, {}
    for name in sorted(takers.tails):
        seen = takers.last.get(name, {})
        missing = sorted(p for p in live_prefixes if t - seen.get(p, 0) > fresh_ms)
        if missing:
            takers_missing[name] = missing
        dirs = takers.dirs.get(name, {})
        wrong = sorted(p for p in live_prefixes if p in dirs and p in makers.directions and dirs[p] != makers.directions[p])
        if wrong:
            takers_wrong_dirs[name] = wrong

    peers = [p for p, _ in up.values()]
    ok = (
        len(up) == len(node_dirs)
        and len(live) >= expected_makers
        and not makers_silent
        and len(makers_publishing) >= expected_makers
        and not stale_nodes
        and not wrong_dirs_nodes
        and not takers_missing
        and not takers_wrong_dirs
        and len(takers.tails) >= args.takers
    )
    report = {
        "time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ok": ok,
        "nodes": {"up": len(up), "total": len(node_dirs), "peers_min": min(peers, default=0),
                  "peers_avg": round(statistics.mean(peers), 1) if peers else 0,
                  "fresh": len(up) - len(stale_nodes), "at_latest_sequence": len(up) - len(behind_nodes),
                  "directions_ok": len(up) - len(wrong_dirs_nodes), "wrong_directions": wrong_dirs_nodes,
                  "stale": stale_nodes, "down": sorted(set(map(os.path.basename, node_dirs)) - set(up))},
        "makers": {"expected": expected_makers, "stopped": sorted(makers.stopped), "live": len(live),
                   "local_only": len(local_only),
                   "publishing": len(makers_publishing),
                   "silent": makers_silent, "published": sum(makers.ok.values()),
                   "publish_failed": sum(makers.failed.values())},
        "propagation_ms": {"p50": pct(delays, 0.5), "p95": pct(delays, 0.95), "max": max(delays, default=0)},
        "takers": {"expected": args.takers, "running": len(takers.tails),
                   "up_to_date": len(takers.tails) - len(takers_missing), "missing": takers_missing,
                   "wrong_directions": takers_wrong_dirs,
                   "updates_received": sum(takers.received.values()), "offline_received": takers.offline},
    }
    return report


def print_report(r):
    n, m, p, tk = r["nodes"], r["makers"], r["propagation_ms"], r["takers"]
    pending = f" (+{m['local_only']} not yet propagated)" if m["local_only"] else ""
    offline = ", offline " + " ".join(f"{k}={v}" for k, v in sorted(tk["offline_received"].items())) if tk["offline_received"] else ""
    print(
        f"{r['time']} {'OK      ' if r['ok'] else 'NOT OK  '}"
        f"nodes {n['up']}/{n['total']} up (peers min {n['peers_min']} avg {n['peers_avg']}), "
        f"{n['fresh']} fresh, {n['at_latest_sequence']} at latest seq, {n['directions_ok']} right directions | "
        f"makers {m['publishing']}/{m['expected']} announcing, {m['live']} online"
        f"{', ' + str(len(m['stopped'])) + ' stopped' if m['stopped'] else ''}"
        f"{pending} | "
        f"propagation p50 {p['p50'] / 1000:.1f}s p95 {p['p95'] / 1000:.1f}s max {p['max'] / 1000:.1f}s | "
        f"takers {tk['up_to_date']}/{tk['running']} up to date, {tk['updates_received']} updates{offline}",
        flush=True,
    )
    if n["down"]:
        print(f"    nodes down: {' '.join(n['down'])}", flush=True)
    if n["stale"]:
        print(f"    nodes missing a fresh announcement: {' '.join(n['stale'])}", flush=True)
    if n["wrong_directions"]:
        print(f"    nodes with directions that differ from the maker's: {' '.join(n['wrong_directions'])}", flush=True)
    if m["silent"]:
        print(f"    makers without a recent announcement: {' '.join(m['silent'])}", flush=True)
    for taker, missing in tk["missing"].items():
        print(f"    {taker} has no recent update from: {' '.join(missing)}", flush=True)
    for taker, wrong in tk["wrong_directions"].items():
        print(f"    {taker} has wrong directions for: {' '.join(wrong)}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--runs", default="/runs", help="folder holding the node-<n> data directories")
    p.add_argument("--logs", default="/logs", help="folder holding the maker-*.log and taker-*.log files")
    p.add_argument("--makers", type=int, default=0, help="makers expected")
    p.add_argument("--takers", type=int, default=0, help="takers expected")
    p.add_argument("--interval", type=int, default=30)
    p.add_argument("--fresh-secs", type=int, default=90,
                   help="an announcement or update older than this is late (makers re-announce every 60 s)")
    args = p.parse_args()
    makers, takers = Makers(), Takers()
    with ThreadPoolExecutor(max_workers=32) as pool:
        while True:
            started = time.monotonic()
            report = round_report(args, pool, makers, takers)
            print_report(report)
            with open(os.path.join(args.logs, "status.json.tmp"), "w") as f:
                json.dump(report, f, indent=2)
            os.replace(os.path.join(args.logs, "status.json.tmp"), os.path.join(args.logs, "status.json"))
            time.sleep(max(1, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
