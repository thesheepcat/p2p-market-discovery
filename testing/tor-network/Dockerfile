# syntax=docker/dockerfile:1
# One Tor-mode node per container: p2p-offers plus its own tor process and hidden service.
# Built by docker-compose.yml in this folder (build context: the repository root).

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ENV CARGO_HTTP_TIMEOUT=120 CARGO_NET_RETRY=10
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p p2p-offers \
    && mkdir -p /out && cp target/release/p2p-offers /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends tor netcat-openbsd ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/p2p-offers /usr/local/bin/
COPY testing/tor-network/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
