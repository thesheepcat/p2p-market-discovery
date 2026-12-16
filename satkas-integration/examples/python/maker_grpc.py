#!/usr/bin/env python3
"""satkas maker over the p2p-market-discovery gRPC API (Unix socket).

Announces "I'm ONLINE" (a signed MakerOnline: the swap directions served and the swap endpoint)
every 60 seconds, and "I'm OFFLINE" (a signed MakerOffline) on Ctrl+C or SIGTERM. Prices and
amounts are not published: takers ask the maker directly at its swap endpoint.

Setup, from the repository root:
    pip install grpcio grpcio-tools protobuf coincurve
    python -m grpc_tools.protoc -I proto -I crates/discovery-node/proto \\
        --python_out=satkas-integration/examples/python/gen \\
        --grpc_python_out=satkas-integration/examples/python/gen \\
        proto/api.proto crates/discovery-node/proto/makers.proto

Run:
    python satkas-integration/examples/python/maker_grpc.py --data-dir ~/.p2p-market-discovery \\
        --secret-hex <satkas node key> --swap-endpoint <where takers reach the swap server> \\
        --swap-type kas2btc --swap-type btc2kas
"""
import argparse
import asyncio
import hashlib
import os
import signal
import sys
import time

import grpc
from coincurve import PrivateKey

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import api_pb2  # noqa: E402
import api_pb2_grpc  # noqa: E402
import makers_pb2  # noqa: E402

TTL_MS = 180_000  # the node refuses announcements that live longer than 3 minutes
REFRESH_S = 60    # re-announce well before expiry; the node does not decide this, the maker does
ONLINE_DOMAIN = b"makers-online/v1/online\0"
OFFLINE_DOMAIN = b"makers-online/v1/offline\0"


# ---- signing ------------------------------------------------------------------------------------

def sign(secret: bytes, domain: bytes, body: bytes) -> bytes:
    """BIP340 Schnorr signature over SHA-256(domain || body), with the satkas node key."""
    return PrivateKey(secret).sign_schnorr(hashlib.sha256(domain + body).digest())


# satkas swap type -> network swap direction (from_asset, to_asset), seen from the taker's side:
# kas2btc means "a taker swaps KAS into BTC with this maker". The same table as satkas
# (satkas/core/p2p/discovery_client.py). LN is the asset code for Lightning.
SWAP_TYPE_DIRECTION = {
    "kas2btc": ("KAS", "BTC"),
    "btc2kas": ("BTC", "KAS"),
    "kas2sat": ("KAS", "LN"),
    "sat2kas": ("LN", "KAS"),
}


def signed_online(secret: bytes, swap_endpoint: str, directions: list, features: dict) -> bytes:
    """A signed Envelope saying "I'm ONLINE". `directions` are (from_asset, to_asset) pairs seen
    from the taker's side: ("KAS", "BTC") means a taker can swap KAS into BTC with this maker."""
    now_ms = int(time.time() * 1000)
    online = makers_pb2.MakerOnline(
        version=1,
        key_type=makers_pb2.SECP256K1_SCHNORR,
        maker_pubkey=PrivateKey(secret).public_key_xonly.format(),  # 32-byte x-only key
        created_at_ms=now_ms,
        expires_at_ms=now_ms + TTL_MS,
        sequence=now_ms,  # strictly increasing: the creation time in ms
        directions=[makers_pb2.SwapDirection(from_asset=f, to_asset=t) for f, t in directions],
        swap_endpoint=swap_endpoint,
        features=[makers_pb2.Feature(key=k, value=str(v)) for k, v in features.items()],
        trust_proofs=[],  # placeholder for a future proof of trust (PoW, bond, ...): empty for now
    )
    body = online.SerializeToString()
    return makers_pb2.Envelope(online=makers_pb2.Signed(body=body, signature=sign(secret, ONLINE_DOMAIN, body))).SerializeToString()


def signed_offline(secret: bytes) -> bytes:
    """A signed Envelope saying "I'm OFFLINE": every node drops the maker at once."""
    now_ms = int(time.time() * 1000)
    offline = makers_pb2.MakerOffline(
        version=1,
        key_type=makers_pb2.SECP256K1_SCHNORR,
        maker_pubkey=PrivateKey(secret).public_key_xonly.format(),
        created_at_ms=now_ms,
        sequence=now_ms,  # greater than the last MakerOnline's sequence
    )
    body = offline.SerializeToString()
    return makers_pb2.Envelope(offline=makers_pb2.Signed(body=body, signature=sign(secret, OFFLINE_DOMAIN, body))).SerializeToString()


# ---- gRPC ---------------------------------------------------------------------------------------

def connect(data_dir: str):
    """The stub, and the metadata every call carries (the cookie, if the daemon wrote one)."""
    channel = grpc.aio.insecure_channel(
        f"unix:{os.path.abspath(data_dir)}/node.sock",
        # Without this, grpc-python sends the socket path as the HTTP/2 authority and the daemon refuses it.
        options=[("grpc.default_authority", "localhost")],
    )
    cookie_path = os.path.join(data_dir, ".cookie")
    auth = [("authorization", open(cookie_path).read().strip())] if os.path.exists(cookie_path) else []
    return api_pb2_grpc.NodeStub(channel), auth


async def publish(stub, auth, envelope: bytes, what: str) -> None:
    try:
        await stub.PublishSigned(api_pb2.PublishSignedRequest(envelope=envelope), metadata=auth)
        print(f"published {what}")
    except grpc.aio.AioRpcError as e:
        # FAILED_PRECONDITION: no peer on the makers topic yet. INVALID_ARGUMENT: the message was refused.
        print(f"publish {what} failed: {e.code().name}: {e.details()}")


async def main(args) -> None:
    secret = bytes.fromhex(args.secret_hex) if args.secret_hex else os.urandom(32)
    directions = [SWAP_TYPE_DIRECTION[t] for t in dict.fromkeys(args.swap_type or ["kas2btc", "btc2kas"])]
    stub, auth = connect(args.data_dir)
    stopping = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stopping.set)
    print(f"maker {PrivateKey(secret).public_key_xonly.format().hex()[:12]}… serving "
          + ", ".join(f"{f}->{t}" for f, t in directions))
    while not stopping.is_set():
        await publish(stub, auth, signed_online(secret, args.swap_endpoint, directions, {}), "online")
        try:  # re-announce every REFRESH_S, and at once whenever the directions or endpoint change
            await asyncio.wait_for(stopping.wait(), REFRESH_S)
        except asyncio.TimeoutError:
            pass
    await publish(stub, auth, signed_offline(secret), "offline")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-market-discovery"))
    p.add_argument("--secret-hex", help="32-byte secp256k1 secret key, hex (default: a random key)")
    p.add_argument("--swap-endpoint", required=True)
    p.add_argument("--swap-type", action="append", choices=list(SWAP_TYPE_DIRECTION),
                   help="satkas swap type served (repeatable; default kas2btc and btc2kas)")
    asyncio.run(main(p.parse_args()))
