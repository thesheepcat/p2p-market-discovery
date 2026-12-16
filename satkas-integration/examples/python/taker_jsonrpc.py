#!/usr/bin/env python3
"""satkas taker over the p2p-market-discovery JSON-RPC API (WebSocket).

Keeps a live list of the makers that are ONLINE: reads the current list, then applies every
change. Prices and amounts are not on the network: ask a maker at its swap endpoint.
The daemon needs `[jsonrpc] enabled = true`.

Setup:
    pip install "websockets>=14"

Run (optionally only makers a taker can swap KAS into BTC with):
    python satkas-integration/examples/python/taker_jsonrpc.py --data-dir ~/.p2p-market-discovery [--from KAS --to BTC]
"""
import argparse
import asyncio
import itertools
import json
import os

import websockets


class OnlineMakers:
    """The taker's view of who is online, keyed by maker public key."""

    def __init__(self):
        self.makers = {}

    def put(self, maker: dict) -> None:
        self.makers[maker["maker_pubkey_hex"]] = maker
        directions = ", ".join(f"{d['from_asset']}->{d['to_asset']}" for d in maker["directions"])
        print(f"maker {maker['maker_pubkey_hex'][:12]}… at {maker['swap_endpoint']}: {directions} ({len(self.makers)} makers)")

    def drop(self, pubkey: str, reason: str) -> None:
        if self.makers.pop(pubkey, None) is not None:
            print(f"maker {pubkey[:12]}… offline ({reason}) ({len(self.makers)} makers)")


class JsonRpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code  # -32602 invalid input, 1001 no peer to publish to, 1002 shutting down, 1003 internal, 1004 bootstrap node


class JsonRpc:
    """Minimal JSON-RPC 2.0 client over one WebSocket: replies go to their call, events to `events`."""

    def __init__(self, ws):
        self.ws = ws
        self.ids = itertools.count(1)
        self.pending: dict[int, asyncio.Future] = {}
        self.events: asyncio.Queue = asyncio.Queue()  # None marks the end of the connection
        self.reader = asyncio.create_task(self._read())

    async def call(self, method: str, params=None):
        i = next(self.ids)
        reply = self.pending[i] = asyncio.get_running_loop().create_future()
        try:
            await self.ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": method, "params": params or {}}))
            msg = await reply
        finally:
            del self.pending[i]
        if "error" in msg:
            raise JsonRpcError(msg["error"]["code"], msg["error"]["message"])
        return msg["result"]

    async def _read(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                if msg.get("id") in self.pending:
                    self.pending[msg["id"]].set_result(msg)
                elif msg.get("method") == "event":
                    self.events.put_nowait(msg["params"]["result"])
        except websockets.ConnectionClosed:
            pass
        for reply in self.pending.values():
            if not reply.done():
                reply.set_exception(ConnectionError("connection to the node closed"))
        self.events.put_nowait(None)


def auth_headers(data_dir: str) -> dict:
    """The cookie header, if the daemon wrote a cookie (it may run with require_cookie = false)."""
    path = os.path.join(data_dir, ".cookie")
    return {"authorization": open(path).read().strip()} if os.path.exists(path) else {}


async def main(args) -> None:
    makers = OnlineMakers()
    # Empty fields match any asset.
    direction = {"from_asset": args.from_asset or "", "to_asset": args.to_asset or ""}
    async with websockets.connect(args.url, additional_headers=auth_headers(args.data_dir)) as ws:
        rpc = JsonRpc(ws)

        async def load():
            for maker in (await rpc.call("onlineMakers", direction))["makers"]:
                makers.put(maker)

        # Subscribe to events before reading the list, so no change is missed in between.
        await rpc.call("subscribeEvents", direction)
        await load()
        while (event := await rpc.events.get()) is not None:
            if event["kind"] in ("maker_online", "maker_updated"):
                makers.put(event["maker"])
            elif event["kind"] == "maker_offline":  # reason: announced, expired, evicted or no_longer_matches
                makers.drop(event["maker_pubkey_hex"], event["reason"])
            elif event["kind"] == "lagged":  # this client fell behind and missed events: reload the list
                await load()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-market-discovery"))
    p.add_argument("--url", default="ws://127.0.0.1:9470")
    p.add_argument("--from", dest="from_asset", help="only makers a taker can swap this asset away to")
    p.add_argument("--to", dest="to_asset", help="only makers a taker can receive this asset from")
    try:
        asyncio.run(main(p.parse_args()))
    except KeyboardInterrupt:
        pass
