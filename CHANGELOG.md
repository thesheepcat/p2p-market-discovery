# Changelog

Each release's notes start with its section below. Before releasing, bump `version` in `[workspace.package]` of `Cargo.toml` and add a `## [<version>]` section here: the push to `main` that carries the new version publishes the GitHub release `v<version>`.

## [0.1.0]

First release.

### p2p-market-discovery (daemon)

- Peer-to-peer network of market-maker availability: signed `MakerOnline` / `MakerOffline` announcements (Ed25519 or BIP340 secp256k1) on the GossipSub topic `makers-online/v1`, with peer discovery through Kademlia and Identify.
- Tor mode: outbound connections only through the Tor SOCKS proxy to onion addresses, a loopback-only listener behind the node's onion service, onion-only swap endpoints and contacts, per-peer stream isolation. Clearnet mode for networks that do not need Tor.
- Validation of every announcement (signature, size, lifetime, sequence, swap directions, endpoint, per-maker rate limit) before it is stored or forwarded; offline tombstones and sequence floors against replays.
- Local APIs: gRPC on a Unix socket and JSON-RPC (HTTP and WebSocket) on a loopback port, both with cookie authentication; a browser-origin allowlist for JSON-RPC. List the online makers, follow them as a stream of events (optionally filtered by swap direction), publish signed announcements.
- Dedicated bootstrap nodes, connection limits with eviction, peer rotation, Prometheus/OpenMetrics metrics.

### p2p-market-announcer

- New daemon that keeps a maker announced as online through a local `p2p-market-discovery` daemon's JSON-RPC API, so the maker's swap daemon never joins the peer-to-peer network.
- Static TOML configuration: the maker's secp256k1 key (the satkas node key), satkas swap types (`kas2btc`, `btc2kas`, `kas2sat`, `sat2kas`), swap endpoint, optional contacts and features. Announces the maker offline when stopped.
- Publishes the same messages a satkas maker publishes itself.

### satkas integration

- Integration guide and maker/taker examples in Python and TypeScript, over gRPC and JSON-RPC.
