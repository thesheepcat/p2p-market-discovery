# syntax=docker/dockerfile:1
# One Tor-mode node per container: p2p-market-discovery plus its own tor process and hidden service.
# The same image runs p2p-market-announcer makers (run-announcer.sh), in the network namespace of
# their node. Built by docker-compose.yml in this folder (build context: the repository root).

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ENV CARGO_HTTP_TIMEOUT=120 CARGO_NET_RETRY=10
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p p2p-market-discovery -p p2p-market-announcer \
    && mkdir -p /out && cp target/release/p2p-market-discovery target/release/p2p-market-announcer /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends tor socat ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY testing/tor-network/entrypoint.sh testing/tor-network/run-announcer.sh /usr/local/bin/
RUN chmod 0755 /usr/local/bin/entrypoint.sh /usr/local/bin/run-announcer.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
