# syntax=docker/dockerfile:1
# Makers, takers and the monitor of the Tor network test: the unchanged Python examples from
# satkas-integration/examples/python, plus monitor.py. Build context: the repository root.

FROM python:3.12-slim
RUN pip install --no-cache-dir --retries 10 --timeout 120 grpcio grpcio-tools protobuf coincurve
WORKDIR /app
COPY proto/api.proto proto/
COPY crates/discovery-node/proto/makers.proto proto/
RUN mkdir gen && python -m grpc_tools.protoc -I proto --python_out=gen --grpc_python_out=gen \
        proto/api.proto proto/makers.proto
COPY satkas-integration/examples/python/maker_grpc.py satkas-integration/examples/python/taker_grpc.py ./
COPY testing/tor-network/clients/run-client.sh testing/tor-network/clients/monitor.py ./
RUN chmod 0755 run-client.sh
ENTRYPOINT ["/app/run-client.sh"]
