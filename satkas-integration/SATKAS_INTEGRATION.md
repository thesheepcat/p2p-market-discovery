# satkas integration

How a satkas maker and a satkas taker use a local `p2p-offers` daemon to publish and receive offer books. The daemon joins the peer-to-peer network; satkas never talks to other nodes directly.

```
satkas maker ──signed book──▶ p2p-offers daemon ◀──── peer-to-peer network ────▶ p2p-offers daemon ──books, events──▶ satkas taker
```

The maker signs its books itself with its satkas node key and hands the daemon only the signed bytes, so the key never leaves satkas. The daemon checks every message, forwards it to the network and keeps the current books of every maker in memory for local takers.

Working examples for every combination are in [`examples/`](examples/):

| | gRPC | JSON-RPC |
| --- | --- | --- |
| Python maker | [`python/maker_grpc.py`](examples/python/maker_grpc.py) | [`python/maker_jsonrpc.py`](examples/python/maker_jsonrpc.py) |
| Python taker | [`python/taker_grpc.py`](examples/python/taker_grpc.py) | [`python/taker_jsonrpc.py`](examples/python/taker_jsonrpc.py) |
| TypeScript maker | [`typescript/maker_grpc.ts`](examples/typescript/maker_grpc.ts) | [`typescript/maker_jsonrpc.ts`](examples/typescript/maker_jsonrpc.ts) |
| TypeScript taker | [`typescript/taker_grpc.ts`](examples/typescript/taker_grpc.ts) | [`typescript/taker_jsonrpc.ts`](examples/typescript/taker_jsonrpc.ts) |

Each file runs on its own; its header lists the setup and the command line. See [Running the examples](#8-running-the-examples).

## 1. Choosing an API

The daemon offers the same calls through two APIs. Use either; a maker and a taker on the same daemon may use different ones.

| | gRPC | JSON-RPC 2.0 |
| --- | --- | --- |
| Transport | Unix socket `<data_dir>/node.sock` | WebSocket and HTTP on `127.0.0.1:9470` |
| Enabled | always | `[jsonrpc] enabled = true` |
| Schema | [`proto/api.proto`](../proto/api.proto), typed, needs generated code | plain JSON, no generated code |
| Event stream | server stream (`Events`) | subscription (`subscribeEvents`), WebSocket only |
| Libraries | Python `grpcio`, Node `@grpc/grpc-js` | Python `websockets`, Node `ws`, the browser's `WebSocket` |
| Reachable from a browser | no | yes, with `allowed_origins` |

Both carry signed offers in the same protobuf format ([`offer.proto`](../crates/offer-node/proto/offer.proto)): gRPC as bytes, JSON-RPC as hex. A maker therefore needs protobuf for signing whichever API it uses; a JSON-RPC taker needs no protobuf at all.

## 2. Connecting

**Cookie.** At every start the daemon writes a random cookie to `<data_dir>/.cookie` (readable only by its owner). Every request must carry it; read the file when connecting, since it changes when the daemon restarts. The default `data_dir` is `~/.p2p-offers`.

For local development and testing only, `[api] require_cookie = false` in `node.toml` turns the check off on both APIs: requests without the cookie are accepted, and a cookie that is sent is ignored. Any local process can then use the daemon, publishing included, and the daemon logs a warning at startup. The JSON-RPC origin check stays on. Clients should still send the cookie, since a production daemon requires it; the examples below always do.

**gRPC.** Connect to `unix:<data_dir>/node.sock` and send the cookie in the `authorization` metadata of every call.

> **grpc-python:** pass the channel option `("grpc.default_authority", "localhost")`. Without it grpc-python sends the socket path as the HTTP/2 authority, and every call fails with `INTERNAL: Stream removed`. Node's `@grpc/grpc-js` needs nothing.

**JSON-RPC.** Enable it in `node.toml`:

```toml
[jsonrpc]
enabled         = true
listen          = "127.0.0.1:9470"   # loopback only
allowed_origins = []                 # browser pages allowed to connect, e.g. ["http://localhost:5173"]
```

Connect to `ws://127.0.0.1:9470` (or POST to `http://127.0.0.1:9470` for single calls) with the cookie in the `authorization` header. A wrong or missing cookie is refused with HTTP 401 before the WebSocket opens.

Browsers cannot set headers on a WebSocket, so a browser page passes the cookie in the URL instead: `ws://127.0.0.1:9470/?token=<cookie>`. Every request that carries an `Origin` header (all browsers send one) is refused with HTTP 403 unless that origin is listed in `allowed_origins`, so an ordinary web page cannot reach the daemon. Clients outside a browser send no `Origin` and are unaffected.

Messages follow JSON-RPC 2.0. `params` is an object; send `{}` for calls without arguments.

```json
→ {"jsonrpc":"2.0","id":1,"method":"offers","params":{"market":"KAS-BTC"}}
← {"jsonrpc":"2.0","id":1,"result":{"books":[...]}}
← {"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"..."}}
```

## 3. Maker

### Lifecycle

1. **Start:** publish the book.
2. **Every 60 seconds:** publish it again with a new `created_at_ms`, `expires_at_ms` and a higher `sequence`. Also publish at once when prices change, but at most one message every 10 seconds (see the rate limit below).
3. **Shutdown:** publish a signed `Cancel`. Every node removes the book at once. This replaces the satkas `server_goodbye`.
4. **Crash:** nothing to do. Every node drops the book on its own when `expires_at_ms` passes (at most 3 minutes).

A book always holds the maker's whole ladder for one market; each new one replaces the previous one everywhere. satkas uses market `KAS-BTC`.

### The book

A `MakerBook` maps onto the satkas `server_ping` payload:

| `MakerBook` field | Value | satkas |
| --- | --- | --- |
| `version` | `1` | |
| `key_type` | `SECP256K1_SCHNORR` (or `ED25519`) | |
| `maker_pubkey` | 32-byte x-only public key | `pubkey` |
| `market` | `KAS-BTC` | |
| `created_at_ms` | now, Unix milliseconds | `ts` |
| `expires_at_ms` | at most `created_at_ms + 180000` | |
| `sequence` | strictly increasing per maker and market; `created_at_ms` works | |
| `sides` | one `SideBook { swap_type, levels }` per swap type, each level `{ price, min_amount, max_amount }` | `sat2kas`, `kas2sat`, `btc2kas`, `kas2btc` lists |
| `swap_endpoint` | where takers reach the maker's swap server | `swap_endpoint` / `onion` |
| `features` | `Feature { key, value }` pairs | `features` |
| `contact` | optional maker node addresses (`/…/p2p/<peer id>`), at most 4 | |

The node refuses a book that breaks any of these rules:

- The signed envelope is at most 4096 bytes.
- `market` is `BASE-QUOTE`, upper-case letters or digits, 2–16 characters each.
- At most 8 sides, each `swap_type` unique, 1–16 characters of `a-z`, `0-9` or `_`.
- At most 32 levels per side; `price > 0`, `max_amount > 0`, `min_amount ≤ max_amount`, prices unique within a side.
- At most 8 features; keys 1–32 characters, values at most 128.
- `swap_endpoint` (or at least one `contact`) is present: printable ASCII, at most 256 characters, an optional `http://` or `https://` prefix and an optional port. A daemon in Tor mode accepts only `.onion` (v3) hosts; a clearnet daemon accepts only non-onion hosts.
- `created_at_ms` is at most 30 seconds in the future, the book has not expired, and `expires_at_ms ≤ created_at_ms + 180000`.
- `sequence` is greater than the last one seen from this maker for this market.
- Rate limit, per maker and market: 3 messages at once, then 1 every 10 seconds.
- At most 8 live books per maker key (one per market).

### Signing

Serialize the `MakerBook` with protobuf, sign the bytes, and wrap them in an `Envelope`:

```
body      = MakerBook.serialize()
signature = BIP340_Schnorr_sign(secret, SHA-256("p2p-offers/v1/book\0" || body))      # 64 bytes
envelope  = Envelope { book: Signed { body, signature } }.serialize()
```

The domain string ends with a zero byte. A `Cancel` is signed the same way with the domain `"p2p-offers/v1/cancel\0"` and wrapped as `Envelope { cancel: Signed { … } }`; its `sequence` must be greater than the last book's. With `key_type = ED25519` the signature is Ed25519 over `domain || body` directly, without hashing first.

Libraries: Python `coincurve` (`PrivateKey(secret).sign_schnorr(digest)`, `public_key_xonly`), Node `@noble/curves` (`schnorr.sign(digest, secret)`, `schnorr.getPublicKey`). The maker examples contain complete `signed_book` / `signed_cancel` functions.

### Publishing

| | gRPC | JSON-RPC |
| --- | --- | --- |
| Publish a book or cancel | `PublishSigned(PublishSignedRequest { envelope: bytes })` | `publishSigned` with `{"envelope_hex": "<hex>"}`, result `{}` |

The daemon checks the message exactly like one received from the network, stores it and broadcasts it. Publishing fails, and nothing is sent, when:

| Cause | gRPC status | JSON-RPC code |
| --- | --- | --- |
| The message breaks a rule above, or the hex is malformed | `INVALID_ARGUMENT` | `-32602` |
| No peer is subscribed to the market yet (the node has just started) | `FAILED_PRECONDITION` | `1001` |
| The daemon is shutting down | `UNAVAILABLE` | `1002` |

A failed refresh needs no special handling: the next one, 60 seconds later, tries again.

## 4. Taker

### Flow

1. `Subscribe` to the market (once per daemon; harmless to repeat, and not needed when the market is in `[markets] subscribe` of `node.toml`).
2. Open the event stream.
3. Read the current books with `Offers` and load each one into the order book.
4. Apply every event: added or updated → replace the maker; removed → drop the maker; lagged → read `Offers` again.

Open the event stream before reading `Offers`, so nothing changes unseen in between. Events then repeat at most a little of what `Offers` returned, which `replace_maker` absorbs.

A daemon that has just started holds no books: it receives each maker's book with that maker's next refresh, so the order book fills within about 60 to 90 seconds.

### gRPC

| Call | Request | Response |
| --- | --- | --- |
| `Subscribe` / `Unsubscribe` | `MarketRequest { market }` | `Empty` |
| `Offers` | `OffersRequest { market, swap_type }` (`swap_type` optional: only books quoting it) | `OffersResponse { books: [StoredBook] }` |
| `Events` | `EventsRequest { market }` (optional filter) | stream of `NodeEvent` |

A `StoredBook` holds `book` (the `MakerBook`), `envelope` (the signed bytes as received), `received_at_ms`, `maker_pubkey_hex` and `satkas_payload_json`, the book as a satkas `server_ping` payload in JSON text.

`NodeEvent.kind` is one of `book_added` / `book_updated` (a `StoredBook`), `book_removed` (`maker_pubkey_hex`, `market`, `key_type`, `reason`: `CANCELLED`, `EXPIRED` or `EVICTED`), `lagged` (`missed`), `peer_connected`, `peer_disconnected`, `below_min_peers` and `publish_failed`.

### JSON-RPC

| Method | Params | Result |
| --- | --- | --- |
| `subscribe` / `unsubscribe` | `{"market": "KAS-BTC"}` | `{}` |
| `offers` | `{"market": "KAS-BTC", "swap_type": "sat2kas"}` (`swap_type` optional) | `{"books": [book, ...]}` |
| `subscribeEvents` | `{"market": "KAS-BTC"}` (optional filter) | a subscription id |
| `unsubscribeEvents` | `[subscription id]` | `true` |

Events arrive as notifications:

```json
{"jsonrpc":"2.0","method":"event","params":{"subscription":"<id>","result":{"kind":"book_added","book":{...}}}}
```

A `book`:

```json
{
  "maker_pubkey_hex": "9d8dd1ecdd1c…",
  "key_type": "SECP256K1_SCHNORR",
  "market": "KAS-BTC",
  "sequence": 1765562000000,
  "created_at_ms": 1765562000000,
  "expires_at_ms": 1765562180000,
  "received_at_ms": 1765562000012,
  "swap_endpoint": "abc…xyz.onion:8080",
  "envelope_hex": "0a…",
  "satkas_payload": { "swap_endpoint": "…", "onion": "…", "ts": 1765562000.0, "expires_at": 1765562180.0, "features": {}, "sat2kas": [{"price": 101, "min_amount": 10000, "max_amount": 500000}] }
}
```

Event `kind`s: `book_added` and `book_updated` (with `book`), `book_removed` (with `maker_pubkey_hex`, `key_type`, `market` and `reason`: `cancelled`, `expired` or `evicted`), `lagged` (with `missed`), `peer_connected`, `peer_disconnected`, `below_min_peers` and `publish_failed`.

### The satkas payload

`satkas_payload` (JSON-RPC) and `satkas_payload_json` (gRPC) render a book in the shape satkas already handles, ready for `Orderbook.replace_maker(maker_pubkey_hex, payload["swap_endpoint"], payload)`:

| Key | Value |
| --- | --- |
| `swap_endpoint` | the book's `swap_endpoint` |
| `onion` | the same, present only for `.onion` endpoints |
| `ts`, `expires_at` | `created_at_ms` and `expires_at_ms` in seconds |
| `features` | object of the book's features |
| `sat2kas`, `kas2sat`, … | one list per side: `[{"price", "min_amount", "max_amount"}]` |

The maker's public key is not in the payload; it is `maker_pubkey_hex`. On `book_removed`, call `Orderbook.drop_maker(maker_pubkey_hex)` whatever the reason.

## 5. Other calls

| gRPC | JSON-RPC | Purpose |
| --- | --- | --- |
| `Status` | `status` | peer ID, network mode, connected peers, mesh per market, book sizes, peer scores |
| `ContactAddresses` | `contactAddresses` | addresses other nodes can reach this daemon at |
| `Metrics` | `metrics` | the node's Prometheus metrics as text |

## 6. Errors

| Situation | gRPC | JSON-RPC |
| --- | --- | --- |
| Missing or wrong cookie (unless `require_cookie = false`) | `UNAUTHENTICATED` | HTTP 401, no connection |
| Browser origin not in `allowed_origins` | – | HTTP 403, no connection |
| Invalid input (bad market, malformed or refused message) | `INVALID_ARGUMENT` | `-32602` |
| Unknown method | `UNIMPLEMENTED` | `-32601` |
| No peer subscribed to the market | `FAILED_PRECONDITION` | `1001` |
| Daemon shutting down | `UNAVAILABLE` | `1002` |
| Internal error | `INTERNAL` | `1003` |

## 7. Browser taker

A browser page can follow the book over JSON-RPC once its origin is listed in `allowed_origins`. The cookie has to reach the page some other way, for example from the local application that serves it.

```ts
const ws = new WebSocket(`ws://127.0.0.1:9470/?token=${cookie}`);
ws.onopen = () => {
  ws.send(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "subscribeEvents", params: { market: "KAS-BTC" } }));
  ws.send(JSON.stringify({ jsonrpc: "2.0", id: 2, method: "offers", params: { market: "KAS-BTC" } }));
};
ws.onmessage = ({ data }) => {
  const msg = JSON.parse(data);
  if (msg.id === 2) msg.result.books.forEach(showBook);
  else if (msg.method === "event") handleEvent(msg.params.result);
};
```

## 8. Running the examples

The examples need a running daemon with at least one peer on the market, since a node with no peers refuses to publish. The JSON-RPC examples also need `[jsonrpc] enabled = true`. Run them from the repository root unless noted; the Python examples default to `~/.p2p-offers` and the JSON-RPC ones to `ws://127.0.0.1:9470` (`--data-dir`, `--url` to change). The makers take `--secret-hex` (the 32-byte satkas node key, hex; a random key when left out) and `--swap-endpoint`. Stop a maker with Ctrl+C to send its cancel.

**Python** (3.10 or later):

```sh
pip install grpcio grpcio-tools protobuf coincurve "websockets>=14"
python -m grpc_tools.protoc -I proto -I crates/offer-node/proto \
    --python_out=satkas-integration/examples/python/gen \
    --grpc_python_out=satkas-integration/examples/python/gen \
    proto/api.proto crates/offer-node/proto/offer.proto

python satkas-integration/examples/python/taker_grpc.py
python satkas-integration/examples/python/maker_jsonrpc.py --swap-endpoint swap.example.com
```

**TypeScript** (Node.js 22.18 or later, which runs `.ts` files directly):

```sh
cd satkas-integration/examples/typescript
npm install
node taker_jsonrpc.ts
node maker_grpc.ts --swap-endpoint swap.example.com
npm run check        # type-check with tsc
```

The TypeScript examples load the `.proto` files from the repository at run time, so they need no code generation.
