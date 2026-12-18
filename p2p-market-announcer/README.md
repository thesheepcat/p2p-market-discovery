# p2p-market-announcer

Keeps a market maker announced as online on the p2p-market-discovery network, on the maker's behalf. The maker's own swap daemon never connects to the peer-to-peer network: only the announcer and the `p2p-market-discovery` daemon do. That keeps the maker's swap host out of the network, so peers never see its IP address. Takers reach the maker only at the `swap_endpoint` it announces, such as an onion service.

```
satkas maker (swap daemon)        takers reach it at swap_endpoint only
        ┆
        ┆ static config, written by the maker
        ▼
p2p-market-announcer ──JSON-RPC──▶ p2p-market-discovery ──▶ peer-to-peer network
   (holds the maker key)            (same host, loopback)
```

A maker can instead publish from its own process through the daemon API, as described in [SATKAS_INTEGRATION.md](../satkas-integration/SATKAS_INTEGRATION.md). Use the announcer when the maker should stay separate from the network.

## What it does

- Every `refresh_secs` (60 by default), it signs a new `MakerOnline` with the maker's secp256k1 key (BIP340 Schnorr): the configured swap types, `swap_endpoint`, `contact` and `features`, valid for `ttl_secs`. It then publishes it with the daemon's `publishSigned`.
- If the daemon is unreachable or has no peers yet, it retries every `retry_secs` with the same announcement until the next refresh. The daemon recognizes a repeated announcement as a retry.
- On SIGINT or SIGTERM it publishes a signed `MakerOffline`, so takers drop the maker at once. If that fails, takers drop it when the last announcement expires.
- At startup it waits for the daemon and checks the announcement against the rules for the daemon's network mode. It stops if the network would refuse the announcement, for example an onion `swap_endpoint` on a clearnet network.

Sequence numbers are Unix milliseconds, so they keep increasing across restarts without stored state. The host clock must be roughly right: the network ignores announcements more than 30 s in the future.

## The same announcement as satkas

The announcer publishes the messages a satkas maker publishes itself: the same `MakerOnline` and `MakerOffline`, signed the same way (BIP340 over `SHA-256(domain || body)`), with the same sequence numbers and the same 180 s lifetime. For takers to see and reach the maker as they would see a satkas maker:

- **Key:** use the satkas node key, the secp256k1 key satkas derives from its wallet at `m/44'/111111'/0'/0` (`node_privkey` in satkas). The maker is then announced under the identity its swap daemon signs with. Only secp256k1 keys are accepted.
- **Swap endpoint:** announce the swap daemon's bare onion host, `<56 characters>.onion`, as satkas does. A satkas taker reaches an onion only on port 80: it cannot use an endpoint with another port or a path.
- **One publisher per key:** do not run the announcer while satkas announces the same maker itself (`DiscoveryMakerNode`). Both would publish under the same key, and takers would see the announcement switch between the two.

Unlike satkas, which announces only the swap types it currently has offers for, the announcer always announces the configured ones, and it keeps announcing while the swap daemon is down: stop it when the maker stops.

## Swap types

The maker lists the satkas swap types it serves, by their satkas names:

```toml
[maker]
swap_types = ["kas2btc", "btc2kas", "kas2sat"]
```

The announcer announces each one as a swap direction from the taker's side, using the same table as satkas (`SWAP_TYPE_DIRECTION` in `satkas/core/p2p/discovery_client.py`). An announcer maker and a maker integrated in satkas therefore announce the same thing:

| Swap type | Announced as (`from_asset` → `to_asset`) | A taker... |
| --- | --- | --- |
| `kas2btc` | KAS → BTC | sends KAS, receives BTC |
| `btc2kas` | BTC → KAS | sends BTC, receives KAS |
| `kas2sat` | KAS → LN | sends KAS, receives Lightning sats |
| `sat2kas` | LN → KAS | sends Lightning sats, receives KAS |

An unknown or repeated name stops the announcer at startup. A new satkas swap type needs a line in `SWAP_TYPES` in [src/config.rs](src/config.rs).

## Setup

1. Enable JSON-RPC on the `p2p-market-discovery` daemon (`node.toml`):

   ```toml
   [jsonrpc]
   enabled = true
   ```

2. Build, create a configuration, and add the maker's secp256k1 key: the satkas node key (see [above](#the-same-announcement-as-satkas)), or a new one:

   ```sh
   cargo build --release -p p2p-market-announcer
   cp p2p-market-announcer/announcer.example.toml announcer.toml && chmod 600 announcer.toml
   ./target/release/p2p-market-announcer generate-key          # paste the output into [maker]
   ```

3. Check it, then run it:

   ```sh
   ./target/release/p2p-market-announcer --config announcer.toml check
   ./target/release/p2p-market-announcer --config announcer.toml
   ```

   `check` prints the maker key and what will be announced, and asks the daemon whether it accepts the announcement. It publishes nothing.

The announcer refuses to start if `announcer.toml` contains `secret_key_hex` and is readable by other users. Alternatively, leave the key out of the file and set `P2P_MARKET_ANNOUNCER__MAKER__SECRET_KEY_HEX` in the environment. Every option is described in [announcer.example.toml](announcer.example.toml).

## Limits

The network's limits apply. With the defaults of the discovery nodes:
- at least 1 swap type;
- at most 4 contacts and 8 features;
- an announcement lives at most 180 s;
- each maker may send a burst of 3 messages, then one every 10 s.

The announcer checks them when it starts.
