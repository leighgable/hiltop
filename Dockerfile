# Non-nix build (the nix flake's `.#dockerImage` is the recommended image).
#
# Stage 1: build the release binary. build.rs runs tonic-prost-build, which
# shells out to protoc. No database is needed at build time: sqlx's
# `migrate!` embeds ./migrations and only runtime-checked queries are used.
FROM rust:1-bookworm AS builder
WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

COPY . .
RUN cargo build --release --bin hiltop-service

# Stage 2: minimal runtime. python3 is required by the sandbox (executor.py);
# tini is PID 1 (forwards SIGTERM to hiltop-service, reaps zombies).
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /build/target/release/hiltop-service /usr/local/bin/hiltop-service

# All durable state lives in an external PostgreSQL: provide
# HILTOP_DATABASE_URL (or HILTOP_DATABASE_URL_FILE) at runtime — never bake
# credentials into the image. /data is scratch space for the python sandbox,
# owned by `nobody` so the service (USER below) can write to it.
ENV HILTOP_BIND=0.0.0.0:8080 \
    HILTOP_SANDBOX_DIR=/data/sandbox \
    HILTOP_DB_MIGRATE=false \
    HILTOP_SHUTDOWN_DRAIN_DELAY_SECS=5 \
    HILTOP_SHUTDOWN_GRACE_SECS=20
VOLUME ["/data"]
RUN mkdir -p /data && chown nobody:nogroup /data

EXPOSE 8080
USER nobody
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["hiltop-service"]
