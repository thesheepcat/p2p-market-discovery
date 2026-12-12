#!/usr/bin/env python3
"""satkas maker over the p2p-offers gRPC API (Unix socket).

Publishes the maker's book every 60 seconds and withdraws it (signed Cancel) on Ctrl+C.

Setup, from the repository root:
    pip install grpcio grpcio-tools protobuf coincurve
    python -m grpc_tools.protoc -I proto -I crates/offer-node/proto \\
        --python_out=satkas-integration/examples/python/gen \\
        --grpc_python_out=satkas-integration/examples/python/gen \\
        proto/api.proto crates/offer-node/proto/offer.proto

Run:
    python satkas-integration/examples/python/maker_grpc.py --data-dir ~/.p2p-offers \\
        --secret-hex <satkas node key> --swap-endpoint <where takers reach the swap server>
"""
import argparse
import asyncio
import hashlib
import os
import sys
import time

import grpc
from coincurve import PrivateKey

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import api_pb2  # noqa: E402
import api_pb2_grpc  # noqa: E402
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


# ---- gRPC ---------------------------------------------------------------------------------------

def connect(data_dir: str):
    """The stub, and the metadata every call must carry."""
    channel = grpc.aio.insecure_channel(
        f"unix:{os.path.abspath(data_dir)}/node.sock",
        # Without this, grpc-python sends the socket path as the HTTP/2 authority and the daemon refuses it.
        options=[("grpc.default_authority", "localhost")],
    )
    cookie = open(os.path.join(data_dir, ".cookie")).read().strip()
    return api_pb2_grpc.OfferNodeStub(channel), [("authorization", cookie)]


async def publish(stub, auth, envelope: bytes) -> None:
    try:
        await stub.PublishSigned(api_pb2.PublishSignedRequest(envelope=envelope), metadata=auth)
        print("published")
    except grpc.aio.AioRpcError as e:
        # FAILED_PRECONDITION: no peer subscribed to the market yet. INVALID_ARGUMENT: the message was refused.
        print(f"publish failed: {e.code().name}: {e.details()}")


async def main(args) -> None:
    secret = bytes.fromhex(args.secret_hex) if args.secret_hex else os.urandom(32)
    stub, auth = connect(args.data_dir)
    try:
        while True:
            await publish(stub, auth, signed_book(secret, args.swap_endpoint, current_ladders(), {}))
            await asyncio.sleep(REFRESH_S)  # also publish at once whenever prices change
    finally:
        await publish(stub, auth, signed_cancel(secret))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-offers"))
    p.add_argument("--secret-hex", help="32-byte secp256k1 secret key, hex (default: a random key)")
    p.add_argument("--swap-endpoint", required=True)
    try:
        asyncio.run(main(p.parse_args()))
    except KeyboardInterrupt:
        pass
