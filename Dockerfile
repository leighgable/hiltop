# Stage 1: build the release binary (bundled sqlite compiles C, needs a full
# toolchain; the runtime image stays slim).
FROM rust:1-bookworm AS builder
WORKDIR /build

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
ENV HILTOP_DB=/data/hiltop.db \
    HILTOP_BIND=0.0.0.0:8080
VOLUME ["/data"]
RUN mkdir -p /data

EXPOSE 8080
USER nobody
CMD ["hiltop-service"]
