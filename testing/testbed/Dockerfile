# Testbed image: p2p-market-discovery plus discovery-testbed (adversary and metrics exporter), with iproute2
# for latency emulation. Build from the repository root: `discovery-testbed build`, or
#   docker build -t p2p-market-discovery-testbed:latest -f testing/testbed/Dockerfile .
# REGISTRY selects where the base images come from; CI uses mirror.gcr.io/library, Google's
# public copy of Docker Hub, which needs no Docker Hub login.

ARG REGISTRY=docker.io/library

FROM ${REGISTRY}/rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p p2p-market-discovery -p discovery-testbed \
    && mkdir -p /out && cp target/release/p2p-market-discovery target/release/discovery-testbed /out/

FROM ${REGISTRY}/debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY testing/testbed/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["p2p-market-discovery", "--config", "/data/node.toml"]
