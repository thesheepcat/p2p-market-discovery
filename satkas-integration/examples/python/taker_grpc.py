#!/usr/bin/env python3
"""satkas taker over the p2p-offers gRPC API (Unix socket).

Keeps an order book in step with the network: reads the current books, then applies every change.

Setup, from the repository root:
    pip install grpcio grpcio-tools protobuf
    python -m grpc_tools.protoc -I proto -I crates/offer-node/proto \\
        --python_out=satkas-integration/examples/python/gen \\
        --grpc_python_out=satkas-integration/examples/python/gen \\
        proto/api.proto crates/offer-node/proto/offer.proto

Run:
    python satkas-integration/examples/python/taker_grpc.py --data-dir ~/.p2p-offers
"""
import argparse
import asyncio
import json
import os
import sys

import grpc

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen"))
import api_pb2  # noqa: E402
import api_pb2_grpc  # noqa: E402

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


def connect(data_dir: str):
    """The stub, and the metadata every call must carry."""
    channel = grpc.aio.insecure_channel(
        f"unix:{os.path.abspath(data_dir)}/node.sock",
        # Without this, grpc-python sends the socket path as the HTTP/2 authority and the daemon refuses it.
        options=[("grpc.default_authority", "localhost")],
    )
    cookie = open(os.path.join(data_dir, ".cookie")).read().strip()
    return api_pb2_grpc.OfferNodeStub(channel), [("authorization", cookie)]


def apply_book(orderbook: Orderbook, b) -> None:
    payload = json.loads(b.satkas_payload_json)  # the satkas `server_ping` payload
    orderbook.replace_maker(b.maker_pubkey_hex, payload["swap_endpoint"], payload)


async def main(data_dir: str) -> None:
    stub, auth = connect(data_dir)
    orderbook = Orderbook()
    await stub.Subscribe(api_pb2.MarketRequest(market=MARKET), metadata=auth)
    # Open the event stream before reading the book, so no change is missed in between.
    events = stub.Events(api_pb2.EventsRequest(market=MARKET), metadata=auth)

    async def load_book():
        offers = await stub.Offers(api_pb2.OffersRequest(market=MARKET), metadata=auth)
        for b in offers.books:
            apply_book(orderbook, b)

    await load_book()
    async for event in events:
        kind = event.WhichOneof("kind")
        if kind in ("book_added", "book_updated"):
            apply_book(orderbook, getattr(event, kind))
        elif kind == "book_removed":  # reason: CANCELLED, EXPIRED or EVICTED
            orderbook.drop_maker(event.book_removed.maker_pubkey_hex)
        elif kind == "lagged":  # this client fell behind and missed events: reload the book
            await load_book()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--data-dir", default=os.path.expanduser("~/.p2p-offers"))
    try:
        asyncio.run(main(p.parse_args().data_dir))
    except KeyboardInterrupt:
        pass
