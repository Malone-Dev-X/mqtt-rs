# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake make gcc libc6-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p rs-mqtt-cli

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home mqtt
COPY --from=builder /src/target/release/mqtt /usr/local/bin/mqtt
USER mqtt
EXPOSE 1883 9090
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD curl --fail --silent http://127.0.0.1:9090/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/mqtt"]
CMD ["broker", "--listen", "mqtt://0.0.0.0:1883", "--ops-listen", "0.0.0.0:9090"]
