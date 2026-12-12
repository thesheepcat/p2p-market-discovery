#!/usr/bin/env python3
"""satkas taker over the p2p-offers JSON-RPC API (WebSocket).

Keeps an order book in step with the network: reads the current books, then applies every change.
The daemon needs `[jsonrpc] enabled = true`.

Setup:
    pip install "websockets>=14"

Run:
    python satkas-integration/examples/python/taker_jsonrpc.py --data-dir ~/.p2p-offers
"""
import argparse
import asyncio
import itertools
import json
import os

import websockets

MARKET = "KAS-BTC"


class Orderbook:
    """Stand-in for the satkas Orderbook: same two methods."""

    def __init__(self):
        self.makers = {}

    def replace_maker(self, pubkey: str, swap_endpoint: str, payload: dict) -> None:
        self.makers[pubkey] = payload
        print(f"maker {pubkey[:12]}… at {swap_endpoint}: sat2kas={payload.get('sat2kas')} ({len(self.makers)} makers)")

    def drop_maker(self, pubkey: str) -> None:
        self.makers.pop(pubkey, None)
        print(f"maker {pubkey[:12]}… gone ({len(self.makers)} makers)")


class JsonRpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code  # -32602 invalid input, 1001 no peer on the market, 1002 shutting down, 1003 internal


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


def apply_book(orderbook: Orderbook, book: dict) -> None:
    # `satkas_payload` is the satkas `server_ping` payload.
    orderbook.replace_maker(book["maker_pubkey_hex"], book["swap_endpoint"], book["satkas_payload"])


async def main(args) -> None:
    orderbook = Orderbook()
    cookie = open(os.path.join(args.data_dir, ".cookie")).read().strip()
    async with websockets.connect(args.url, additional_headers={"authorization": cookie}) as ws:
        rpc = JsonRpc(ws)

        async def load_book():
            for book in (await rpc.call("offers", {"market": MARKET}))["books"]:
                apply_book(orderbook, book)

        await rpc.call("subscribe", {"market": MARKET})
        # Subscribe to events before reading the book, so no change is missed in between.
        await rpc.call("subscribeEvents", {"market": MARKET})
        await load_book()
        while (event := await rpc.events.get()) is not None:
            if event["kind"] in ("book_added", "book_updated"):
                apply_book(orderbook, event["book"])
            elif event["kind"] == "book_removed":  # reason: cancelled, expired or evicted
                orderbook.drop_maker(event["maker_pubkey_hex"])
            elif event["kind"] == "lagged":  # this client fell behind and missed events: reload the book
                await load_book()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-offers"))
    p.add_argument("--url", default="ws://127.0.0.1:9470")
    try:
        asyncio.run(main(p.parse_args()))
    except KeyboardInterrupt:
        pass
