# hiltop: **h**uman-**i**n-**l**oop **top**

Lightweight agent harness service. Each session runs an agent loop (model →
tool calls → human-in-the-loop when needed → validated final answer)
over an OpenAI-compatible API over an HTTP/SSE interface. Everything
that can be a tool is a tool a sandboxed Python tool, an optional data
ingestion tool, and even the "ask_human" is a tool. The frst deployment
is a Cube
data-modeling agent: it receives a datasource URI as three UUIDs
(Organization/User/Entity), inspects the data, and returns Cube YAML
(cubes/views/pre-aggregations) as a validated JSON array.

## Security

- A note on security: for data ingestion, the destination comes from the deploy
  config (`HILTOP_INGEST_DIR`), never from the agent which only supplies
  **table + records**. A prompt injection can write batches but can't redirect
  them anywhere. Table names are sanitized against path traversal — limited to
  alphanumerics, `_`, `-`.
- The same philosophy applies to reads: when `HILTOP_DATA_ROOT` is set, the
  harness resolves `Organization/User/Entity` URIs server-side and hands the
  agent a whitelisted file list; the model never searches the filesystem.
- LLM endpoint, API key, and system prompt are runtime env vars — nothing
  secret or deployment-specific is baked into the image.

## Building

### With Nix (any Linux; recommended)

```sh
nix build .#dockerImage        # produces ./result which is hiltop-service.tar.gz
docker load < result           # image: hiltop-service:latest
```

Other flake outputs:

| Output | Contents |
|---|---|
| `.#dockerImage` | layered OCI image tarball (default package) |
| `.#hiltop-service` | the Rust binary alone (no container) |
| `.#sandbox-python` | the Python environment the image uses for the sandbox tool |

Dev shell (Rust toolchain + sandbox venv on `PATH`/`HILTOP_PYTHON`, plus
`protoc` for the gRPC codegen in `build.rs`):

```sh
nix develop
cargo test     # tests bind sockets and spawn python; not run in the nix build sandbox
```

Footgun Note: flakes only see git-tracked files — `git add` new sources before
`nix build`, or the build sees a stale tree.

### Without Nix

Requirements: a recent Rust toolchain (edition 2024), `python3` on `PATH`,
and `protoc` (the `protobuf-compiler`/`protobuf` package of your distro —
`build.rs` generates the gRPC client from `proto/notifications.proto`).

```sh
cargo build --release          # binary: target/release/hiltop-service
cargo test
./target/release/hiltop-service
```

Non-nix multi-stage `Dockerfile` at the repo root (Debian-based, needs no
nix) frowny-face:

```sh
docker build -t hiltop-service .
```

## Deploying

### Any Docker host

```sh
docker run -d --name hiltop \
  -p 8080:8080 \
  -v hiltop-data:/data \
  -v /srv/hiltop-sources:/data/sources:ro \
  -e HILTOP_LLM_BASE_URL=https://your-endpoint/openai/v1 \
  -e HILTOP_LLM_API_KEY=sk-... \
  -e HILTOP_LLM_MODEL=your-model \
  -e HILTOP_DATA_ROOT=/data/sources \
  hiltop-service:latest
# Optional: add `-e HILTOP_GRPC_ENDPOINT=http://rabbitmq-bridge:50051` to the
# run command to forward every harness event to a gRPC notification bridge
# (see proto/notifications.proto). Unset = no forwarding.
```

Or `docker compose up` with the `environment:` block in
`docker-compose.yml` filled in. For a local model on the host, uncomment the
`extra_hosts: host.docker.internal:host-gateway` line and point
`HILTOP_LLM_BASE_URL` at it.

### NixOS — as an OCI container

```nix
# From the host that built the image:
#   nix build .#dockerImage && cp result hiltop-service.tar.gz
{
  virtualisation.oci-containers.containers.hiltop = {
    image = "hiltop-service:latest";
    imageFile = ./hiltop-service.tar.gz;   # pins the exact nix-built image
    ports = [ "8080:8080" ];
    volumes = [
      "hiltop-data:/data"
      "/srv/hiltop-sources:/data/sources:ro"
    ];
    environment = {
      HILTOP_LLM_BASE_URL = "https://your-endpoint/openai/v1";
      HILTOP_LLM_API_KEY_FILE = "/run/secrets/hiltop-llm-key"; # see note below
      HILTOP_LLM_MODEL = "your-model";
      HILTOP_DATA_ROOT = "/data/sources";
      # Optional: forward every harness event to a gRPC notification bridge
      # (see proto/notifications.proto); unset = no forwarding.
      # HILTOP_GRPC_ENDPOINT = "http://rabbitmq-bridge:50051";
    };
  };
}
```

### NixOS — bare systemd service (no container)

- If you dont use Nix, you should start!
```nix
{
  systemd.services.hiltop = {
    wantedBy = [ "multi-user.target" ];
    after = [ "network.target" ];
    serviceConfig = {
      DynamicUser = true;
      StateDirectory = "hiltop";
      ExecStart = "${inputs.hiltop.packages.x86_64-linux.hiltop-service}/bin/hiltop-service";
      Environment = [
        "HILTOP_BIND=0.0.0.0:8080"
        "HILTOP_DB=/var/lib/hiltop/hiltop.db"
        "HILTOP_SANDBOX_DIR=/var/lib/hiltop/sandbox"
        # Python sandbox interpreter with the tool deps (matplotlib/pandas):
        "HILTOP_PYTHON=${inputs.hiltop.packages.x86_64-linux.sandbox-python}/bin/python3"
        "HILTOP_LLM_BASE_URL=https://your-endpoint/openai/v1"
        "HILTOP_LLM_MODEL=your-model"
        # Ingest + datasource resolution:
        "HILTOP_INGEST_DIR=/var/lib/hiltop/ingest" # this probably is unnecessary?
        "HILTOP_DATA_ROOT=/var/lib/hiltop/sources"
        # If you want: forward every harness event to a gRPC notification
        # bridge (see proto/notifications.proto); omit = no forwarding.
        # "HILTOP_GRPC_ENDPOINT=http://rabbitmq-bridge:50051"
      ];
    };
  };

  # as a flake input; expose the port.
  networking.firewall.allowedTCPPorts = [ 8080 ];
}
```

Point `HILTOP_DATA_ROOT` at a directory tree laid out as
`<root>/<organization>/<user>/<entity>/` containing the tabular files for
each request URI.

## Configuration

All runtime knobs are env vars (set at container/service runtime, never baked
into the image):

| Variable | Default | Purpose |
|---|---|---|
| `HILTOP_BIND` | `0.0.0.0:8080` | listen address |
| `HILTOP_DB` | `hiltop.db` | sessions/events SQLite path |
| `HILTOP_SANDBOX_DIR` | system temp | python sandbox working dir |
| `HILTOP_PYTHON` | `python3` from `PATH` | sandbox interpreter (nix venv in the image) |
| `HILTOP_LLM_BASE_URL` | *(unset)* | OpenAI-compatible endpoint, up to `/chat/completions`; unset = agent unconfigured |
| `HILTOP_LLM_MODEL` | — | model name (required when base URL set) |
| `HILTOP_LLM_API_KEY` | — | sent as Bearer; optional for local providers |
| `HILTOP_LLM_API_KEY_FILE` | — | secrets-file fallback for the key (contents trimmed); direct env var wins |
| `HILTOP_LLM_TIMEOUT_SECS` | `120` | per-request LLM timeout |
| `HILTOP_INGEST_DIR` | *(unset)* | enables the `ingest_records` tool (JSONL batches under this dir) |
| `HILTOP_DATA_ROOT` | *(unset)* | enables server-side datasource URI resolution |
| `HILTOP_SYSTEM_PROMPT` | embedded Cube prompt | override the system prompt without rebuilding |
| `HILTOP_APPROVAL_TIMEOUT_SECS` | `300` | how long a loop waits for a human decision |
| `HILTOP_GRPC_ENDPOINT` | *(unset)* | forward every harness event to this gRPC `NotificationService` endpoint (e.g. a gRPC→RabbitMQ bridge); unset = no forwarding, no connection attempts |

The notification contract lives in `proto/notifications.proto`: one unary
`Notify` call per event, carrying the session id and the serde-tagged JSON of
the `HarnessEvent` (discriminate on its `kind` field). Delivery is
best-effort — events published while the endpoint is down are dropped after
logging; the SQLite audit log (`HILTOP_DB`) stays the durable record.

## API quickstart

```sh
# Start a modeling session (session id defaults to the Entity UUID):
curl -X POST localhost:8080/sessions -H 'content-type: application/json' -d '{
  "organization": "123e4567-e89b-12d3-a456-426614174000",
  "user":         "9f1c2a4e-7b3d-4c5e-9a0b-1d2e3f4a5b6c",
  "entity":       "aaaaaaaa-1111-2222-3333-444444444444",
  "description":  "optional hint about the data"
}'

# Poll for the structured result:
curl localhost:8080/sessions/aaaaaaaa-1111-2222-3333-444444444444/result
# -> {"status":"completed","organization":"...","user":"...","entity":"...",
#     "files":[{"file_name":"orders.yml","yaml":"cubes:\n  - ..."}]}
# -> or {"status":"failed","reason":"..."} / {"status":"in_progress"}

# Live progress: GET /sessions/{id}/events (SSE replay + live)
# Human-in-the-loop: GET /sessions/{id}/pending, POST /sessions/{id}/decisions
```
## Next Steps

Currently, the system prompt is built in (but overridable with an env var) and
all traces are saved to an internal sql database. Eventually, we should add the
traces to the gRPC emissions, and hook the agent harness up to GEPA-style prompt
optimization.

Steve has some caching magic for the prompts/traces that we should definitely
move to rather than my gRPC emissions.

Now, the agent's schemas are run through `serde_yaml` to validate the yaml is
well-formed. We should test building the harness with `rtt` as a tool. Then
we can convert the agent's yaml schema to json, convert the tabular data to
json, and then **unify** them and surface any inconsistencies, without bothering
the human-in-the-loop--no more hallucinations because `rtt` never hallucinates.
