#!/usr/bin/env python3
"""satkas taker over the p2p-market-discovery gRPC API (Unix socket).

Keeps a live list of the makers that are ONLINE: reads the current list, then applies every
change. Prices and amounts are not on the network: ask a maker at its swap endpoint.

Setup, from the repository root:
    pip install grpcio grpcio-tools protobuf
    python -m grpc_tools.protoc -I proto -I crates/discovery-node/proto \\
        --python_out=satkas-integration/examples/python/gen \\
        --grpc_python_out=satkas-integration/examples/python/gen \\
        proto/api.proto crates/discovery-node/proto/makers.proto

Run (optionally only makers a taker can swap KAS into BTC with):
    python satkas-integration/examples/python/taker_grpc.py --data-dir ~/.p2p-market-discovery [--from KAS --to BTC]
"""
import argparse
import asyncio
import os
import sys

import grpc

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import api_pb2  # noqa: E402
import api_pb2_grpc  # noqa: E402


class OnlineMakers:
    """The taker's view of who is online, keyed by maker public key."""

    def __init__(self):
        self.makers = {}

    def put(self, pubkey: str, announcement) -> None:
        self.makers[pubkey] = announcement
        directions = ", ".join(f"{d.from_asset}->{d.to_asset}" for d in announcement.directions)
        print(f"maker {pubkey[:12]}… at {announcement.swap_endpoint}: {directions} ({len(self.makers)} makers)")

    def drop(self, pubkey: str, reason: str) -> None:
        if self.makers.pop(pubkey, None) is not None:
            print(f"maker {pubkey[:12]}… offline ({reason}) ({len(self.makers)} makers)")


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


async def main(args) -> None:
    stub, auth = connect(args.data_dir)
    makers = OnlineMakers()
    # Empty fields match any asset.
    direction = api_pb2.DirectionFilter(from_asset=args.from_asset or "", to_asset=args.to_asset or "")
    # Open the event stream before reading the list, so no change is missed in between.
    events = stub.Events(api_pb2.EventsRequest(filter=direction), metadata=auth)

    async def load():
        resp = await stub.OnlineMakers(api_pb2.OnlineMakersRequest(filter=direction), metadata=auth)
        for m in resp.makers:
            makers.put(m.maker_pubkey_hex, m.announcement)

    await load()
    async for event in events:
        kind = event.WhichOneof("kind")
        if kind in ("maker_online", "maker_updated"):
            m = getattr(event, kind)
            makers.put(m.maker_pubkey_hex, m.announcement)
        elif kind == "maker_offline":  # reason: ANNOUNCED, EXPIRED, EVICTED or NO_LONGER_MATCHES
            reason = api_pb2.MakerWentOffline.Reason.Name(event.maker_offline.reason)
            makers.drop(event.maker_offline.maker_pubkey_hex, reason)
        elif kind == "lagged":  # this client fell behind and missed events: reload the list
            await load()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-market-discovery"))
    p.add_argument("--from", dest="from_asset", help="only makers a taker can swap this asset away to")
    p.add_argument("--to", dest="to_asset", help="only makers a taker can receive this asset from")
    try:
        asyncio.run(main(p.parse_args()))
    except KeyboardInterrupt:
        pass
