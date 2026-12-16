# satkas integration

How a satkas maker and a satkas taker use a local `p2p-market-discovery` daemon. The maker announces that it is ONLINE (or OFFLINE), and the taker follows which makers are online. The daemon joins the peer-to-peer network; satkas never talks to other nodes directly.

```
satkas maker ──"I'm ONLINE"──▶ p2p-market-discovery daemon ◀──── peer-to-peer network ────▶ p2p-market-discovery daemon ──online makers, events──▶ satkas taker
                                                                                                                                │
satkas maker's swap server ◀──────────────────────── quotes, swap (directly, not through the network) ───────────────────────────┘
```

The network carries no offers, prices or amounts. A maker announces only:

- the swap directions it serves, such as KAS→BTC, BTC→KAS or KAS→LN;
- where takers reach it (`swap_endpoint`);
- a few optional capability flags (`features`);
- a placeholder for future proofs of trust (`trust_proofs`).

The taker asks the maker for a quote and swaps directly at the maker's swap endpoint.

The maker signs its announcements itself with its satkas node key and hands the daemon only the signed bytes, so the key never leaves satkas. The daemon checks every message, forwards it to the network, and keeps the current list of online makers in memory for local takers.

This guide covers a maker integrated with the network. A maker that should stay entirely separate from it can instead run [p2p-market-announcer](../p2p-market-announcer/README.md) next to the daemon. That daemon holds the maker key and a static description of the maker, and announces it on the maker's behalf, so satkas needs no code for the maker side. Takers always integrate as described here.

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

Both carry signed announcements in the same protobuf format ([`makers.proto`](../crates/discovery-node/proto/makers.proto)): gRPC as bytes, JSON-RPC as hex. A maker therefore needs protobuf for signing whichever API it uses; a JSON-RPC taker needs no protobuf at all.

## 2. Connecting

**Cookie.** At every start the daemon writes a random cookie to `<data_dir>/.cookie`, readable only by its owner. Every request must carry it. Read the file when connecting, since it changes whenever the daemon restarts. The default `data_dir` is `~/.p2p-market-discovery`.

For local development and testing only, `[api] require_cookie = false` in `node.toml` turns the check off on both APIs: requests without the cookie are accepted, and a cookie that is sent is ignored. Any local process can then use the daemon, publishing included, and the daemon logs a warning at startup. The JSON-RPC origin check stays on. Clients should still send the cookie, since a production daemon requires it. The examples always send it when the `.cookie` file exists.

**gRPC.** Connect to `unix:<data_dir>/node.sock` and send the cookie in the `authorization` metadata of every call. The service is `makers.api.v1.Node`.

> **grpc-python:** pass the channel option `("grpc.default_authority", "localhost")`. Without it grpc-python sends the socket path as the HTTP/2 authority, and every call fails with `INTERNAL: Stream removed`. Node's `@grpc/grpc-js` needs nothing.

**JSON-RPC.** Enable it in `node.toml`:

```toml
[jsonrpc]
enabled         = true
listen          = "127.0.0.1:9470"   # loopback only
allowed_origins = []                 # browser pages allowed to connect, e.g. ["http://localhost:5173"]
```

Connect to `ws://127.0.0.1:9470` (or POST to `http://127.0.0.1:9470` for single calls) with the cookie in the `authorization` header. A wrong or missing cookie is refused with HTTP 401 before the WebSocket opens.

A browser cannot set headers on a WebSocket, so a browser page passes the cookie in the URL instead: `ws://127.0.0.1:9470/?token=<cookie>`. Browsers send an `Origin` header with every request. The daemon refuses any request whose `Origin` is not listed in `allowed_origins` with HTTP 403, so an ordinary web page cannot reach it. Clients outside a browser send no `Origin` and are unaffected.

Messages follow JSON-RPC 2.0. `params` is an object; send `{}` for calls without arguments.

```json
→ {"jsonrpc":"2.0","id":1,"method":"onlineMakers","params":{"from_asset":"KAS","to_asset":"BTC"}}
← {"jsonrpc":"2.0","id":1,"result":{"makers":[...]}}
← {"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"..."}}
```

## 3. Maker

### Lifecycle

1. **Start:** publish a `MakerOnline`.
2. **Before it expires:** publish a new one with a new `created_at_ms` and `expires_at_ms` and a higher `sequence`. The examples refresh every 60 seconds with a 180-second lifetime, so two refreshes can be lost before takers drop the maker. How often to refresh is the maker's choice. The node only enforces the limits: a lifetime of at most 180 s, and at most one message every 10 s after a burst of 3. Also publish at once when the directions or the endpoint change.
3. **Shutdown:** publish a signed `MakerOffline`. Every node drops the maker at once. This replaces the satkas `server_goodbye`.
4. **Crash:** nothing to do. Every node drops the maker on its own once `expires_at_ms` passes, at most 3 minutes later.

Each maker key has one entry on the network; each new `MakerOnline` replaces the previous one everywhere.

### The `MakerOnline` message

| Field | Value |
| --- | --- |
| `version` | `1` |
| `key_type` | `SECP256K1_SCHNORR` (the satkas node key) or `ED25519` |
| `maker_pubkey` | 32-byte public key (x-only for secp256k1); also the maker's identity |
| `created_at_ms` | now, Unix milliseconds |
| `expires_at_ms` | at most `created_at_ms + 180000` |
| `sequence` | strictly increasing per maker; `created_at_ms` works |
| `directions` | 1 to 16 `SwapDirection { from_asset, to_asset }`, seen from the taker's side |
| `swap_endpoint` | where takers reach the maker's swap server |
| `contact` | optional maker node addresses (`/…/p2p/<peer id>`), at most 4 |
| `features` | optional `Feature { key, value }` pairs, at most 8 |
| `trust_proofs` | `TrustProof { scheme, data }` entries, at most 4; **leave empty for now** |

**Swap directions.** `from_asset` is what the taker sends and `to_asset` is what the taker receives. So `KAS → BTC` means "a taker can swap KAS into BTC with me", which is the maker's side of satkas `kas2btc`. Asset codes are 2 to 10 upper-case ASCII letters or digits, such as `KAS`, `BTC`, `LN` or `USDT0`. A maker serving both ways lists both directions.

**Trust proofs.** This field is a placeholder for a future proof that a maker is honest: proof of work, a bond, an attestation or an identity. Each entry names its `scheme` (1 to 32 printable ASCII characters, such as `pow/equix` or `bond/kaspa`) and carries up to 1024 bytes of scheme-specific `data`. Nodes check only these limits and relay every scheme unchanged, including schemes they do not know. Takers decide what a proof is worth. No scheme is defined yet, so send none.

### The `MakerOffline` message

| Field | Value |
| --- | --- |
| `version`, `key_type`, `maker_pubkey` | as in `MakerOnline` |
| `created_at_ms` | now |
| `sequence` | greater than the last `MakerOnline`'s |

### Rules

The node refuses a message that breaks any of these:

- The signed envelope is at most 8192 bytes.
- 1 to 16 directions, each with two valid and different asset codes, and no duplicate directions.
- `swap_endpoint`, or at least one `contact`, is present. `swap_endpoint` is printable ASCII, at most 256 characters, with an optional `http://` or `https://` prefix and an optional port. A daemon in Tor mode accepts only `.onion` (v3) hosts; a clearnet daemon accepts only non-onion hosts.
- At most 8 features; keys 1–32 printable characters, values at most 128.
- At most 4 trust proofs; `scheme` 1–32 printable characters, `data` at most 1024 bytes.
- `created_at_ms` is at most 30 seconds in the future and at most 180 seconds in the past, the announcement has not expired, and `expires_at_ms ≤ created_at_ms + 180000`.
- `sequence` is greater than the last one seen from this maker.
- Rate limit per maker: 3 messages at once, then 1 every 10 seconds.

### Signing

Serialize the `MakerOnline` with protobuf, sign the bytes, and wrap them in an `Envelope`:

```
body      = MakerOnline.serialize()
signature = BIP340_Schnorr_sign(secret, SHA-256("makers-online/v1/online\0" || body))   # 64 bytes
envelope  = Envelope { online: Signed { body, signature } }.serialize()
```

The domain string ends with a zero byte. A `MakerOffline` is signed the same way with the domain `"makers-online/v1/offline\0"` and wrapped as `Envelope { offline: Signed { … } }`. With `key_type = ED25519` the signature is Ed25519 over `domain || body` directly, without hashing first.

Libraries: Python `coincurve` (`PrivateKey(secret).sign_schnorr(digest)`, `public_key_xonly`) and Node `@noble/curves` (`schnorr.sign(digest, secret)`, `schnorr.getPublicKey`). The maker examples contain complete `signed_online` / `signed_offline` functions.

### Publishing

| | gRPC | JSON-RPC |
| --- | --- | --- |
| Publish `MakerOnline` or `MakerOffline` | `PublishSigned(PublishSignedRequest { envelope: bytes })` | `publishSigned` with `{"envelope_hex": "<hex>"}`, result `{}` |

The daemon checks the message exactly like one received from the network, stores it and broadcasts it. Publishing fails, and nothing is sent, when:

| Cause | gRPC status | JSON-RPC code |
| --- | --- | --- |
| The message breaks a rule above, or the hex is malformed | `INVALID_ARGUMENT` | `-32602` |
| No peer on the makers topic yet (the node has just started) | `FAILED_PRECONDITION` | `1001` |
| The daemon is shutting down | `UNAVAILABLE` | `1002` |
| The daemon is a dedicated bootstrap node | `FAILED_PRECONDITION` | `1004` |

A failed refresh needs no special handling: the next one tries again. After "no peer on the makers topic" the daemon has already stored the message, so you can also publish the same envelope again: the daemon recognizes it as a retry and broadcasts it once more, instead of refusing it as a stale sequence.

## 4. Taker

### Flow

1. Open the event stream.
2. Read the current online makers with `OnlineMakers` and add each one to the list.
3. Apply every event:
   - `maker_online` or `maker_updated`: add or replace the maker;
   - `maker_offline`: drop the maker (with a filter, reason `NO_LONGER_MATCHES` means it is still online but no longer serves a matching direction);
   - `lagged`: read `OnlineMakers` again.
4. To swap, pick a maker serving the wanted direction and contact it at its `swap_endpoint`.

Open the event stream before reading `OnlineMakers`, so no change goes unseen in between. The first events may then repeat part of what `OnlineMakers` returned, which replacing by maker key absorbs.

Both calls take an optional **direction filter** `{from_asset, to_asset}`, taker's side. An empty field matches any asset:

- `{from_asset: "KAS", to_asset: "BTC"}` returns makers a taker can swap KAS into BTC with;
- `{from_asset: "LN"}` returns makers that accept LN.

On the event stream the filter keeps the list to the makers serving a matching direction:

- `maker_online` when a maker enters that list: it came online, or a refresh added a matching direction;
- `maker_updated` while it stays in it;
- `maker_offline` with reason `NO_LONGER_MATCHES` (`no_longer_matches` in JSON-RPC) when a refresh drops every matching direction. The maker is still online, just no longer for this filter.

Other `maker_offline` events are always sent, because they carry only the maker key: drop the key if you hold it, and ignore it otherwise.

A daemon that has just started knows no makers yet. It learns each maker from that maker's next announcement, so the list fills within about 60 to 90 seconds.

### gRPC

| Call | Request | Response |
| --- | --- | --- |
| `OnlineMakers` | `OnlineMakersRequest { filter: DirectionFilter }` (filter optional) | `OnlineMakersResponse { makers: [OnlineMaker] }` |
| `Events` | `EventsRequest { filter: DirectionFilter }` (filter optional) | stream of `NodeEvent` |

An `OnlineMaker` holds:

- `announcement`: the `MakerOnline`, with `directions`, `swap_endpoint`, `features`, `trust_proofs` and so on;
- `envelope`: the signed bytes as received, which a taker can re-verify;
- `received_at_ms`;
- `maker_pubkey_hex`.

`NodeEvent.kind` is one of:

- `maker_online`: a maker not listed before, as an `OnlineMaker`;
- `maker_updated`: a refresh, as an `OnlineMaker`;
- `maker_offline`: a `MakerWentOffline` with `key_type`, `maker_pubkey_hex` and `reason` (`ANNOUNCED`, `EXPIRED`, `EVICTED`, or `NO_LONGER_MATCHES` on a filtered stream);
- `lagged`, with `missed`;
- `peer_connected`, `peer_disconnected`, `below_min_peers` and `publish_failed`.

### JSON-RPC

| Method | Params | Result |
| --- | --- | --- |
| `onlineMakers` | `{"from_asset": "KAS", "to_asset": "BTC"}` (both optional) | `{"makers": [maker, ...]}` |
| `subscribeEvents` | `{"from_asset": ..., "to_asset": ...}` (both optional) | a subscription id |
| `unsubscribeEvents` | `[subscription id]` | `true` |

Events arrive as notifications:

```json
{"jsonrpc":"2.0","method":"event","params":{"subscription":"<id>","result":{"kind":"maker_online","maker":{...}}}}
```

A `maker`:

```json
{
  "maker_pubkey_hex": "9d8dd1ecdd1c…",
  "key_type": "SECP256K1_SCHNORR",
  "sequence": 1765562000000,
  "created_at_ms": 1765562000000,
  "expires_at_ms": 1765562180000,
  "received_at_ms": 1765562000012,
  "directions": [{"from_asset": "KAS", "to_asset": "BTC"}, {"from_asset": "BTC", "to_asset": "KAS"}],
  "swap_endpoint": "http://abc…xyz.onion:8080",
  "contact": [],
  "features": [{"key": "proto", "value": "2"}],
  "trust_proofs": [],
  "envelope_hex": "0a…"
}
```

`trust_proofs` entries appear as `{"scheme": "...", "data_hex": "..."}`.

Event `kind`s:

- `maker_online` and `maker_updated`, each with `maker`;
- `maker_offline`, with `maker_pubkey_hex`, `key_type` and `reason` (`announced`, `expired`, `evicted`, or `no_longer_matches` on a filtered subscription);
- `lagged`, with `missed`;
- `peer_connected`, `peer_disconnected`, `below_min_peers` and `publish_failed`.

## 5. Other calls

| gRPC | JSON-RPC | Purpose |
| --- | --- | --- |
| `Status` | `status` | peer ID, network mode, connected peers, mesh of the makers topic, number of online makers, peer scores |
| `ContactAddresses` | `contactAddresses` | addresses other nodes can reach this daemon at (for `contact`) |
| `Metrics` | `metrics` | the node's Prometheus metrics as text |

## 6. Errors

| Situation | gRPC | JSON-RPC |
| --- | --- | --- |
| Missing or wrong cookie (unless `require_cookie = false`) | `UNAUTHENTICATED` | HTTP 401, no connection |
| Browser origin not in `allowed_origins` | – | HTTP 403, no connection |
| Invalid input (malformed or refused message, bad params) | `INVALID_ARGUMENT` | `-32602` |
| Unknown method | `UNIMPLEMENTED` | `-32601` |
| No peer on the makers topic | `FAILED_PRECONDITION` | `1001` |
| Daemon shutting down | `UNAVAILABLE` | `1002` |
| Internal error | `INTERNAL` | `1003` |
| Publishing on a dedicated bootstrap node | `FAILED_PRECONDITION` | `1004` |

## 7. Browser or Electron taker

A browser page can follow the online makers over JSON-RPC once its origin is listed in `allowed_origins`. An Electron app has its own origin, such as `app://taker`, and is listed the same way. The cookie has to reach the page some other way, for example from the app's main process. Leave out `?token=` when the daemon runs with `require_cookie = false`.

```ts
const ws = new WebSocket(`ws://127.0.0.1:9470/?token=${cookie}`);
ws.onopen = () => {
  ws.send(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "subscribeEvents", params: {} }));
  ws.send(JSON.stringify({ jsonrpc: "2.0", id: 2, method: "onlineMakers", params: {} }));
};
ws.onmessage = ({ data }) => {
  const msg = JSON.parse(data);
  if (msg.id === 2) msg.result.makers.forEach(showMaker);
  else if (msg.method === "event") handleEvent(msg.params.result); // maker_online, maker_updated, maker_offline, ...
};
```

## 8. Running the examples

The examples need a running daemon with at least one peer, since a node without peers refuses to publish. The JSON-RPC examples also need `[jsonrpc] enabled = true`.

Run them from the repository root unless noted:

- The Python examples use `~/.p2p-market-discovery` and the JSON-RPC ones `ws://127.0.0.1:9470`; change these with `--data-dir` and `--url`.
- The makers take `--secret-hex` (the 32-byte satkas node key in hex; a random key when left out), `--swap-endpoint` and `--swap-type`. `--swap-type` takes the satkas swap types `kas2btc`, `btc2kas`, `kas2sat` and `sat2kas`, each announced as satkas announces it: `kas2btc` as KAS → BTC, `kas2sat` as KAS → LN. It can be repeated and defaults to `kas2btc` and `btc2kas`.
- The takers take an optional `--from` / `--to` direction filter.
- Stop a maker with Ctrl+C (or SIGTERM) to send its `MakerOffline`.

**Python** (3.10 or later):

```sh
pip install grpcio grpcio-tools protobuf coincurve "websockets>=14"
python -m grpc_tools.protoc -I proto -I crates/discovery-node/proto \
    --python_out=satkas-integration/examples/python/gen \
    --grpc_python_out=satkas-integration/examples/python/gen \
    proto/api.proto crates/discovery-node/proto/makers.proto

python satkas-integration/examples/python/taker_grpc.py --from KAS
python satkas-integration/examples/python/maker_jsonrpc.py --swap-endpoint swap.example.com --swap-type kas2btc --swap-type kas2sat
```

**TypeScript** (Node.js 22.18 or later, which runs `.ts` files directly):

```sh
cd satkas-integration/examples/typescript
npm install
node taker_jsonrpc.ts
node maker_grpc.ts --swap-endpoint swap.example.com --swap-type kas2btc
npm run check        # type-check with tsc
```

The TypeScript examples load the `.proto` files from the repository at run time, so they need no code generation.
