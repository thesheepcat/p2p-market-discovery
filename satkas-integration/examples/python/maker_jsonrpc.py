#!/usr/bin/env python3
"""satkas maker over the p2p-offers JSON-RPC API (WebSocket).

Publishes the maker's book every 60 seconds and withdraws it (signed Cancel) on Ctrl+C.
The daemon needs `[jsonrpc] enabled = true`.

Setup, from the repository root:
    pip install "websockets>=14" protobuf coincurve
    protoc -I crates/offer-node/proto --python_out=satkas-integration/examples/python/gen offer.proto

Run:
    python satkas-integration/examples/python/maker_jsonrpc.py --data-dir ~/.p2p-offers \\
        --secret-hex <satkas node key> --swap-endpoint <where takers reach the swap server>
"""
import argparse
import asyncio
import hashlib
import itertools
import json
import os
import sys
import time

import websockets
from coincurve import PrivateKey

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import offer_pb2  # noqa: E402

MARKET = "KAS-BTC"
TTL_MS = 180_000  # the node refuses books that live longer than 3 minutes
REFRESH_S = 60
BOOK_DOMAIN = b"p2p-offers/v1/book\0"
CANCEL_DOMAIN = b"p2p-offers/v1/cancel\0"


# ---- signing ------------------------------------------------------------------------------------

def sign(secret: bytes, domain: bytes, body: bytes) -> bytes:
    """BIP340 Schnorr signature over SHA-256(domain || body), with the satkas node key."""
    return PrivateKey(secret).sign_schnorr(hashlib.sha256(domain + body).digest())


def signed_book(secret: bytes, swap_endpoint: str, ladders: dict, features: dict) -> bytes:
    """A signed Envelope with the maker's whole book. `ladders` has the satkas shape:
    {"sat2kas": [{"price": 101, "min_amount": 10, "max_amount": 500}], ...}."""
    now_ms = int(time.time() * 1000)
    book = offer_pb2.MakerBook(
        version=1,
        key_type=offer_pb2.SECP256K1_SCHNORR,
        maker_pubkey=PrivateKey(secret).public_key_xonly.format(),  # 32-byte x-only key
        market=MARKET,
        created_at_ms=now_ms,
        expires_at_ms=now_ms + TTL_MS,
        sequence=now_ms,  # strictly increasing: the creation time in ms
        swap_endpoint=swap_endpoint,
        sides=[offer_pb2.SideBook(swap_type=t, levels=[offer_pb2.PriceLevel(**lvl) for lvl in levels])
               for t, levels in ladders.items()],
        features=[offer_pb2.Feature(key=k, value=str(v)) for k, v in features.items()],
    )
    body = book.SerializeToString()
    return offer_pb2.Envelope(book=offer_pb2.Signed(body=body, signature=sign(secret, BOOK_DOMAIN, body))).SerializeToString()


def signed_cancel(secret: bytes) -> bytes:
    """A signed Envelope withdrawing the maker's book (the satkas `server_goodbye`)."""
    now_ms = int(time.time() * 1000)
    cancel = offer_pb2.Cancel(
        version=1,
        key_type=offer_pb2.SECP256K1_SCHNORR,
        maker_pubkey=PrivateKey(secret).public_key_xonly.format(),
        market=MARKET,
        created_at_ms=now_ms,
        sequence=now_ms,  # greater than the last book's sequence
    )
    body = cancel.SerializeToString()
    return offer_pb2.Envelope(cancel=offer_pb2.Signed(body=body, signature=sign(secret, CANCEL_DOMAIN, body))).SerializeToString()


# ---- satkas side (replace with the real maker state) ---------------------------------------------

def current_ladders() -> dict:
    return {
        "sat2kas": [{"price": 101, "min_amount": 10_000, "max_amount": 500_000}],
        "kas2sat": [{"price": 99, "min_amount": 10_000, "max_amount": 500_000}],
    }


# ---- JSON-RPC -----------------------------------------------------------------------------------

class JsonRpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code  # -32602 invalid input, 1001 no peer on the market, 1002 shutting down, 1003 internal


class JsonRpc:
    """Minimal JSON-RPC 2.0 client over one WebSocket."""

    def __init__(self, ws):
        self.ws = ws
        self.ids = itertools.count(1)
        self.pending: dict[int, asyncio.Future] = {}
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
        except websockets.ConnectionClosed:
            pass
        for reply in self.pending.values():
            if not reply.done():
                reply.set_exception(ConnectionError("connection to the node closed"))


async def publish(rpc: JsonRpc, envelope: bytes) -> None:
    try:
        await rpc.call("publishSigned", {"envelope_hex": envelope.hex()})
        print("published")
    except JsonRpcError as e:
        print(f"publish failed: {e}")


async def main(args) -> None:
    secret = bytes.fromhex(args.secret_hex) if args.secret_hex else os.urandom(32)
    cookie = open(os.path.join(args.data_dir, ".cookie")).read().strip()
    async with websockets.connect(args.url, additional_headers={"authorization": cookie}) as ws:
        rpc = JsonRpc(ws)
        try:
            while True:
                await publish(rpc, signed_book(secret, args.swap_endpoint, current_ladders(), {}))
                await asyncio.sleep(REFRESH_S)  # also publish at once whenever prices change
        finally:
            await publish(rpc, signed_cancel(secret))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-offers"))
    p.add_argument("--url", default="ws://127.0.0.1:9470")
    p.add_argument("--secret-hex", help="32-byte secp256k1 secret key, hex (default: a random key)")
    p.add_argument("--swap-endpoint", required=True)
    try:
        asyncio.run(main(p.parse_args()))
    except KeyboardInterrupt:
        pass
