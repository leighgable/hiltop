# Stage 1: build the release binary (bundled sqlite compiles C, needs a full
# toolchain; the runtime image stays slim). build.rs runs tonic-prost-build,
# which shells out to protoc.
FROM rust:1-bookworm AS builder
WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

COPY . .
RUN cargo build --release --bin hiltop-service

# Stage 2: minimal runtime. python3 is required by the sandbox (executor.py).
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /build/target/release/hiltop-service /usr/local/bin/hiltop-service

# Persistent data: sessions, context memory, and the event audit log.
# Owned by `nobody` so the service (USER below) can create its SQLite db;
# docker copies this ownership into freshly created volumes.
ENV HILTOP_DB=/data/hiltop.db \
    HILTOP_BIND=0.0.0.0:8080
VOLUME ["/data"]
RUN mkdir -p /data && chown nobody:nogroup /data

EXPOSE 8080
USER nobody
CMD ["hiltop-service"]
