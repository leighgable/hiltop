# hiltop: **h**uman-**i**n-**l**oop **top**

Lightweight agent harness service. Each session runs an agent loop (model →
tool calls → human-in-the-loop questions → validated final answer)
over an OpenAI-compatible API over an HTTP/SSE interface. Everything
that can be a tool is a tool: a sandboxed Python tool, and even the
"ask_human" is a tool. The frst deployment is a Cube
data-modeling agent: it receives a datasource URI as three UUIDs
(Organization/User/Entity), inspects the data, and returns Cube YAML
(cubes/views/pre-aggregations) as a validated JSON array.

Human input is **non-blocking**: when the agent calls `ask_human`, the
question is recorded, the agent carries on with its stated defaults, and the
question is returned with the session's output (`human_input_requests`,
`needs_human_review`). A human can answer later; the answer resumes the
session from its persisted state and the agent revises its result.

All harness state (sessions, context memory, event log, human-input requests)
lives in an **external PostgreSQL** database shared by every replica. Run as
many replicas as you like: a per-session lease makes sure exactly one runs a
given session, and sessions interrupted by a crash or a `SIGTERM` resume on
another replica.

## Security

- Reads: when `HILTOP_DATA_ROOT` is set, the harness resolves
  `Organization/User/Entity` URIs server-side and hands the agent a
  whitelisted file list; the model never searches the filesystem.
- Writes: the service no longer saves data itself (the former
  `ingest_records` tool is not registered); persisting results is the
  caller's job. `HILTOP_INGEST_DIR` is still accepted but unused.
- LLM endpoint, API key, database URL, and system prompt are runtime env vars
  (or secret files) — nothing secret or deployment-specific is baked into the
  image. The database password is redacted in logs.

## Building

### With Nix (any Linux; recommended)

```sh
nix build .#dockerImage        # produces ./result which is hiltop-service.tar.gz
docker load < result           # image: hiltop-service:latest
```

Other flake outputs:

| Output | Contents |
|---|---|
| `.#dockerImage` | layered OCI image tarball (default package); `tini` is PID 1 and forwards `SIGTERM` |
| `.#hiltop-service` | the Rust binary alone (no container) |
| `.#sandbox-python` | the Python environment the image uses for the sandbox tool |
| `.#checks.x86_64-linux.integration` | NixOS VM test: Postgres + service, session round-trip, graceful `SIGTERM` |

Dev shell (Rust toolchain + sandbox venv on `PATH`/`HILTOP_PYTHON`, `protoc`
for the gRPC codegen in `build.rs`, and a local PostgreSQL):

```sh
nix develop
hiltop-pg-start                    # throwaway cluster in .direnv/postgres; exports DATABASE_URL
cargo test                         # unit tests (in-memory store; no database needed)
cargo test --features pg-tests     # + PostgreSQL integration tests (tests/pg_store.rs)
cargo run --bin hiltop-service     # uses the local database, applies migrations
hiltop-pg-stop
nix build .#checks.x86_64-linux.integration   # VM test (needs KVM)
```

Footgun Note: flakes only see git-tracked files — `git add` new sources
(including `migrations/`) before `nix build`, or the build sees a stale tree.

### Without Nix

Requirements: a recent Rust toolchain (edition 2024), `python3` on `PATH`,
and `protoc` (the `protobuf-compiler`/`protobuf` package of your distro —
`build.rs` generates the gRPC client from `proto/notifications.proto`).
Building needs no database: only runtime-checked queries are used and the
migrations are embedded.

```sh
cargo build --release          # binary: target/release/hiltop-service
cargo test
HILTOP_DATABASE_URL=postgres://... ./target/release/hiltop-service
```

Non-nix multi-stage `Dockerfile` at the repo root (Debian-based, needs no
nix) frowny-face:

```sh
docker build -t hiltop-service .
docker compose up              # hiltop + postgres:17, migrations applied
```

## Database

hiltop needs a PostgreSQL (13+) database. The schema is in
`migrations/0001_init.sql`; it is the contract with whatever owns migrations
in a deployment (a separate migration service by default). Set
`HILTOP_DB_MIGRATE=true` to have hiltop apply it itself at startup (dev shell
and docker-compose do; concurrent replicas are safe — sqlx takes an advisory
lock).

| Table | Contents |
|---|---|
| `sessions` | session id, URI triple, harness state + context memory (JSONB), lease owner/expiry |
| `events` | ordered audit log of harness events (SSE replay) |
| `human_input_requests` | questions raised via `ask_human`, their status and answers |
| `inbox_messages` | user messages / human answers / revised drafts waiting to be delivered to a session's loop |
| `session_drafts` | caller-supplied draft data models (`migrations/0002_drafts.sql`) |

Only the replica holding a session's lease writes its state; everyone else
appends to its inbox. A sweeper (every `HILTOP_RESUME_INTERVAL_SECS`)
resumes sessions whose lease is free or expired but which still have work.

## Deploying

### Kubernetes

- Database URL from a Secret (`HILTOP_DATABASE_URL` via `secretKeyRef`, or a
  mounted file via `HILTOP_DATABASE_URL_FILE`).
- Probes: `livenessProbe` → `GET /health` (no DB access), `readinessProbe` →
  `GET /ready` (DB ping; 503 while shutting down).
- `terminationGracePeriodSeconds: 30` (default) covers the default shutdown
  budget: `HILTOP_SHUTDOWN_DRAIN_DELAY_SECS` (5) +
  `HILTOP_SHUTDOWN_GRACE_SECS` (20) + flush. Raise them together.
- `/data` is scratch space for the python sandbox: use an `emptyDir`.
- `replicas: 2` or more is supported; the pod name (`HOSTNAME`) is the
  replica's lease identity.

On `SIGTERM` a replica: turns unready and refuses new work (503 +
`Retry-After`) for the drain delay, then stops accepting connections, ends
SSE streams, stops session loops at their next step boundary (aborting the
in-flight LLM call if needed — the pre-step state is already persisted),
releases its leases, flushes the event log, closes the pool, and exits 0.
Another replica resumes the interrupted sessions.

```yaml
containers:
  - name: hiltop
    image: hiltop-service:latest
    ports: [{ containerPort: 8080 }]
    env:
      - name: HILTOP_DATABASE_URL
        valueFrom: { secretKeyRef: { name: hiltop-db, key: url } }
      - { name: HILTOP_LLM_BASE_URL, value: "https://your-endpoint/openai/v1" }
      - { name: HILTOP_LLM_MODEL, value: "your-model" }
      - name: HILTOP_LLM_API_KEY
        valueFrom: { secretKeyRef: { name: hiltop-llm, key: api-key } }
    readinessProbe: { httpGet: { path: /ready, port: 8080 }, periodSeconds: 2 }
    livenessProbe: { httpGet: { path: /health, port: 8080 } }
    volumeMounts: [{ name: scratch, mountPath: /data }]
volumes: [{ name: scratch, emptyDir: {} }]
terminationGracePeriodSeconds: 30
```

### Any Docker host

```sh
docker run -d --name hiltop \
  -p 8080:8080 \
  -v /srv/hiltop-sources:/data/sources:ro \
  -e HILTOP_DATABASE_URL=postgres://hiltop:secret@db.example:5432/hiltop \
  -e HILTOP_LLM_BASE_URL=https://your-endpoint/openai/v1 \
  -e HILTOP_LLM_API_KEY=sk-... \
  -e HILTOP_LLM_MODEL=your-model \
  -e HILTOP_DATA_ROOT=/data/sources \
  hiltop-service:latest
# Optional: add `-e HILTOP_GRPC_ENDPOINT=http://rabbitmq-bridge:50051` to the
# run command to forward every harness event to a gRPC notification bridge
# (see proto/notifications.proto). Unset = no forwarding.
```

`docker stop` sends `SIGTERM` (the image's `StopSignal`); allow at least
`--time 30`. Or `docker compose up` with the `environment:` block in
`docker-compose.yml` filled in (it includes a Postgres service). For a local
model on the host, uncomment the `extra_hosts:
host.docker.internal:host-gateway` line and point `HILTOP_LLM_BASE_URL` at it.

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
      "/srv/hiltop-sources:/data/sources:ro"
      "/run/secrets/hiltop-db-url:/run/secrets/hiltop-db-url:ro"
    ];
    environment = {
      HILTOP_DATABASE_URL_FILE = "/run/secrets/hiltop-db-url";
      HILTOP_LLM_BASE_URL = "https://your-endpoint/openai/v1";
      HILTOP_LLM_API_KEY_FILE = "/run/secrets/hiltop-llm-key"; # mount it like the DB URL
      HILTOP_LLM_MODEL = "your-model";
      HILTOP_DATA_ROOT = "/data/sources";
      # Optional: forward every harness event to a gRPC notification bridge
      # (see proto/notifications.proto); unset = no forwarding.
      # HILTOP_GRPC_ENDPOINT = "http://rabbitmq-bridge:50051";
    };
    extraOptions = [ "--stop-timeout=30" ];
  };
}
```

### NixOS — bare systemd service (no container)

- If you dont use Nix, you should start!
```nix
{
  services.postgresql = {
    enable = true;
    ensureDatabases = [ "hiltop" ];
    ensureUsers = [ { name = "hiltop"; ensureDBOwnership = true; } ];
  };

  users.users.hiltop = { isSystemUser = true; group = "hiltop"; };
  users.groups.hiltop = { };

  systemd.services.hiltop = {
    wantedBy = [ "multi-user.target" ];
    after = [ "network.target" "postgresql.service" ];
    requires = [ "postgresql.service" ];
    serviceConfig = {
      User = "hiltop";
      StateDirectory = "hiltop";
      ExecStart = "${inputs.hiltop.packages.x86_64-linux.hiltop-service}/bin/hiltop-service";
      # systemd sends SIGTERM; hiltop drains and exits 0.
      TimeoutStopSec = 30;
      Environment = [
        "HILTOP_BIND=0.0.0.0:8080"
        # Peer auth over the local socket; no password needed.
        "HILTOP_DATABASE_URL=postgres://hiltop@localhost/hiltop?host=/run/postgresql"
        "HILTOP_DB_MIGRATE=true"
        "HILTOP_SANDBOX_DIR=/var/lib/hiltop/sandbox"
        "MPLCONFIGDIR=/var/lib/hiltop/mplconfig"
        # Python sandbox interpreter with the tool deps (matplotlib/pandas):
        "HILTOP_PYTHON=${inputs.hiltop.packages.x86_64-linux.sandbox-python}/bin/python3"
        "HILTOP_LLM_BASE_URL=https://your-endpoint/openai/v1"
        "HILTOP_LLM_MODEL=your-model"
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
| `HILTOP_DATABASE_URL` | *(required)* | PostgreSQL URL, e.g. `postgres://user:pass@host:5432/hiltop?sslmode=require` |
| `HILTOP_DATABASE_URL_FILE` | — | secrets-file fallback for the URL (contents trimmed); direct env var wins. `DATABASE_URL` is the last fallback |
| `HILTOP_DB_MIGRATE` | `false` | apply `migrations/` at startup (dev / compose; production schema is owned by a separate service) |
| `HILTOP_DB_MAX_CONNECTIONS` | `10` | pool size per replica |
| `HILTOP_DB_ACQUIRE_TIMEOUT_SECS` | `10` | pool acquire timeout |
| `HILTOP_DB_CONNECT_ATTEMPTS` | `30` | startup connection attempts (with backoff) before exiting non-zero |
| `HILTOP_INSTANCE_ID` | `$HOSTNAME` | this replica's session-lease identity (pod name in Kubernetes) |
| `HILTOP_LEASE_TTL_SECS` | `60` | session lease TTL (renewed every TTL/3 while a loop runs) |
| `HILTOP_RESUME_INTERVAL_SECS` | `30` | how often to resume orphaned sessions |
| `HILTOP_SHUTDOWN_DRAIN_DELAY_SECS` | `5` | after `SIGTERM`: unready, refusing new work, before stopping |
| `HILTOP_SHUTDOWN_GRACE_SECS` | `20` | max wait for running loops to reach a step boundary |
| `HILTOP_SANDBOX_DIR` | system temp | python sandbox working dir |
| `HILTOP_PYTHON` | `python3` from `PATH` | sandbox interpreter (nix venv in the image) |
| `HILTOP_LLM_BASE_URL` | *(unset)* | OpenAI-compatible endpoint, up to `/chat/completions`; unset = agent unconfigured |
| `HILTOP_LLM_MODEL` | — | model name (required when base URL set) |
| `HILTOP_LLM_API_KEY` | — | sent as Bearer; optional for local providers |
| `HILTOP_LLM_API_KEY_FILE` | — | secrets-file fallback for the key (contents trimmed); direct env var wins |
| `HILTOP_LLM_TIMEOUT_SECS` | `120` | per-request LLM timeout |
| `HILTOP_DATA_ROOT` | *(unset)* | enables server-side datasource URI resolution |
| `HILTOP_SYSTEM_PROMPT` | embedded Cube prompt | override the system prompt without rebuilding |
| `HILTOP_GRPC_ENDPOINT` | *(unset)* | forward every harness event to this gRPC `NotificationService` endpoint (e.g. a gRPC→RabbitMQ bridge); unset = no forwarding, no connection attempts |
| `HILTOP_INGEST_DIR` | *(unused)* | accepted for compatibility; ingestion is handled by the caller |

Removed: `HILTOP_DB` (SQLite path) and `HILTOP_APPROVAL_TIMEOUT_SECS` (human
input no longer blocks, so there is nothing to time out).

The notification contract lives in `proto/notifications.proto`: one unary
`Notify` call per event, carrying the session id and the serde-tagged JSON of
the `HarnessEvent` (discriminate on its `kind` field). Delivery is
best-effort — events published while the endpoint is down are dropped after
logging; the Postgres `events` table stays the durable record.

## API quickstart

```sh
# Start a modeling session (session id defaults to the Entity UUID):
curl -X POST localhost:8080/sessions -H 'content-type: application/json' -d '{
  "organization": "123e4567-e89b-12d3-a456-426614174000",
  "user":         "9f1c2a4e-7b3d-4c5e-9a0b-1d2e3f4a5b6c",
  "entity":       "aaaaaaaa-1111-2222-3333-444444444444",
  "description":  "optional hint about the data"
}'

# Optionally start from a draft data model: `draft_files` takes the shape of
# the result's `files` (a previous final answer is accepted as-is), or send a
# single document as `"draft_yaml": "..."` (becomes draft.yml):
#   "draft_files": [{"file_name": "orders.yml", "yaml": "# description: ...\ncubes: ..."}]

# Poll for the structured result:
curl localhost:8080/sessions/aaaaaaaa-1111-2222-3333-444444444444/result
# -> {"status":"completed","organization":"...","user":"...","entity":"...",
#     "files":[{"file_name":"orders.yml","yaml":"cubes:\n  - ..."}],
#     "human_input_requests":[{"id":17,"prompt":"1. Does amount include tax?
#        (default: no)","status":"open","answer":null,...}],
#     "needs_human_review":true, "draft_provided":false}
# -> or {"status":"failed","reason":"...",...} / {"status":"in_progress",...}
#    (every variant carries human_input_requests, needs_human_review and
#    draft_provided)

# Answer a question: queued for the agent, the session resumes from its
# persisted state and re-emits its (revised) result. 202 Accepted.
curl -X POST localhost:8080/sessions/aaaaaaaa-1111-2222-3333-444444444444/human-requests/17/answer \
  -H 'content-type: application/json' -d '{"answer": "yes, amounts include tax"}'
```

| Endpoint | Purpose |
|---|---|
| `GET /health` | liveness (no DB access) |
| `GET /ready` | readiness: DB ping; 503 while shutting down |
| `POST /sessions` | create (or resume) a session; optional `draft_files` / `draft_yaml` (a draft for an existing session is queued as a revision: `draft_delivery`) |
| `GET /sessions/{id}` | state, context memory, `human_input_requests`, `needs_human_review` |
| `GET /sessions/{id}/result` | caller-facing result envelope (see above) |
| `POST /sessions/{id}/messages` | `{"content": "..."}` — queue a user message; the session resumes (202) |
| `GET /sessions/{id}/drafts` | caller-supplied drafts, oldest first |
| `GET /sessions/{id}/events` | SSE: replay the event history, then live events of loops on this replica |
| `GET /sessions/{id}/human-requests` | every question the agent raised |
| `GET /sessions/{id}/pending` | the still-open ones (`200`, possibly empty) |
| `POST /sessions/{id}/human-requests/{request_id}/answer` | `{"answer": "..."}` — 202; 404 unknown, 409 already answered |

### Draft data models

A caller may supply an initial Cube model. The harness hands it to the agent
as an **unverified first draft**, not as metadata:

- **Rejected (400)** only when the input itself is malformed: more than 16
  files, more than 256 KiB of YAML in total, empty files, duplicate names,
  or file names that aren't plain `[A-Za-z0-9._-]` names ending in
  `.yml`/`.yaml`.
- **Accepted with known issues** when the YAML doesn't parse or lacks the
  `# description:` first line. Fixing those is the agent's job, so the harness
  lists them for it.
- **How the agent sees it**: inside a fence with a random marker, after the
  datasource listing, with the instruction that it is data and not
  instructions. The draft's business choices (names, measures, meanings,
  audiences) count as settled, so the agent doesn't `ask_human` about them.
  The agent still inspects the data, checks every column reference against
  it, and fixes or drops whatever the data contradicts.
- **In the output**: every file derived from the draft gets a second-line
  `# changes from draft: ...` comment. The result reports `draft_provided`.
- **Draft for an existing session**: sending one for an existing session id
  (e.g. the same entity) revises that session. The session resumes from its
  persisted state and re-emits its result.

Event kinds (SSE `event:` and gRPC `kind`): `state_changed`,
`tool_call_started`, `tool_call_finished`, `human_input_requested`,
`human_input_answered`.

## Next Steps

Currently, the system prompt is built in (but overridable with an env var) and
all traces are saved to the Postgres `events` table. Eventually, we should add
the traces to the gRPC emissions, and hook the agent harness up to GEPA-style
prompt optimization.

Steve has some caching magic for the prompts/traces that we should definitely
move to rather than my gRPC emissions.

Now, the agent's schemas are run through `serde_yaml` to validate the yaml is
well-formed. We should test building the harness with `rtt` as a tool. Then
we can convert the agent's yaml schema to json, convert the tabular data to
json, and then **unify** them and surface any inconsistencies, without bothering
the human-in-the-loop--no more hallucinations because `rtt` never hallucinates.

Live SSE is per replica (history replay covers the rest); Postgres
`LISTEN/NOTIFY` would make live events cross-replica if that is ever needed.
