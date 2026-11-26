# Implementation Plan: non-blocking human input, Postgres state, graceful shutdown

## Implementation status: DONE

All phases are implemented and verified:
- `cargo test`: 50 unit/router tests.
- `cargo test --features pg-tests`: 6 more against real Postgres.
- `nix flake check`: NixOS VM test with Postgres and graceful SIGTERM.
- `nix build .#dockerImage`, then `docker stop` (tini → SIGTERM): exit 0.
- `docker compose up` / `stop`: exit 0.
- Manual two-instance handover with a fake LLM.

Decisions taken from the `[LKG]` answers, and deviations from the plan below:

| Topic | Implemented |
|---|---|
| Output | Requests are appended to the **API result envelope**: `human_input_requests` + `needs_human_review` on `/result`, `/sessions/{id}`, `/pending`, `/human-requests` (Q1). |
| Answers / messages | Instead of the 409 / `version` approach, an **inbox** table (`inbox_messages`). Handlers only append to it. The lease holder drains it into the context atomically at agent-turn boundaries, reopening finished sessions. Answers therefore resume the session from its Postgres state and redo only the outstanding work (Q2), and a running loop's context can't be clobbered. |
| SQLite data | Discarded; no migration tool (Q3). |
| Replicas | Leases + heartbeat + resume sweeper implemented (Q4). A local re-kick closes the "message arrived after the last inbox check" race on one replica; the sweeper covers it across replicas. |
| SSE | Per-replica live events + history replay; no LISTEN/NOTIFY (Q5). |
| Ingest | `ingest_records` is no longer registered. `HILTOP_INGEST_DIR` is still accepted and still set in the image, but unused (Q6). The `tools` crate keeps the module. |
| Migrations | `migrations/0001_init.sql` is the schema contract. hiltop applies it only with `HILTOP_DB_MIGRATE=true` (default **false**; the image sets false; the dev shell and compose set true) (Q7). |
| API | `/decisions` removed (no alias); `/pending` is 200 + array; event `ts` is RFC 3339; `/messages` and `/answer` return **202** with `delivery: started\|queued` (Q8). |
| Init | **tini** is the image entrypoint, without `-g`, so only hiltop gets SIGTERM and the python sandbox keeps serving in-flight calls. The Debian `Dockerfile` does the same (Q9). |
| Crates | sqlx **0.9** (`tls-rustls-ring-native-roots`, so `SSL_CERT_FILE` / private CAs work). It requires static SQL, so `concat!` is used for shared column lists. |
| Layout | New: `src/store.rs` (trait + `MemoryStore` test double), `src/runner.rs` (leases, sweeper, shutdown), `src/human.rs` (replaces `approval.rs`), `tests/pg_store.rs`. |

---

Original plan (status at the time: proposal). Covers three changes plus their effect on the nix build:

1. Drop the approval timeout. Human-input requests no longer block the loop.
   They are recorded, the agent carries on, and the requests are appended to
   the session's output.
2. Replace the embedded SQLite database (`rusqlite`, `HILTOP_DB`) with an
   external PostgreSQL database for session state, session IDs, context memory,
   the event log and human-input requests.
3. Shut axum down gracefully when Kubernetes sends `SIGTERM`.
4. Update `flake.nix` (docker image + dev shell) to match. Also update the
   README, `Dockerfile` and `docker-compose.yml` so they stay consistent.

The phases are ordered so that each one compiles and passes tests before the
next one starts.

---

## 0. Current state (for reference)

| Concern | Where | Today |
|---|---|---|
| Human input | `src/approval.rs`, `engine.rs` (`AwaitingHumanApproval` arm), `llm.rs` (`ask_human` interception) | `ApprovalBroker` keeps an in-memory `oneshot` for each session. `wait_for_decision` blocks the loop for up to `HILTOP_APPROVAL_TIMEOUT_SECS` (default 300 s), then falls through with `HumanDecision::Timeout`. |
| Persistence | `src/db.rs` (`DbPool` wraps `Arc<Mutex<rusqlite::Connection>>`) | Two tables, `sessions` and `events`. Every transition is saved by awaiting `save_state`. Events are written by the `EventBus` writer task. |
| DB users | `state.rs` (`Session::transition_to`), `engine.rs`, `events.rs` (writer task), `server.rs` (all handlers, SSE replay) | — |
| Shutdown | `server.rs` `main` | `axum::serve(listener, app).await`. There is no signal handling. The binary is PID 1 in the nix image, so with no handler it ignores `SIGTERM` and Kubernetes SIGKILLs it when the grace period runs out. `EventBus::close()` exists but is never called. |
| Image | `flake.nix` `dockerImages` | Sets `HILTOP_DB=/data/hiltop.db`. `/data` is created for SQLite. The source filter excludes `*.db*`. |

Note: `flake.nix` has an uncommitted change (`pkgs.nodejs` in the dev shell).
Leave it alone and keep it out of these commits unless it is wanted.

---

## Phase 1: Non-blocking human-input requests (no timeout)

### Target behaviour

- The agent calls `ask_human`. The harness records the question, publishes an
  event, and answers the tool call with a synthetic tool result along the lines
  of: *"Your question has been recorded for human review and will be returned
  with your output. No answer will arrive during this run. Proceed with your
  stated defaults."* The loop then goes straight back to `AwaitingAgent`, with
  no waiting.
- When the session finishes (Completed or Failed), every human-input request
  it raised is appended to its output. See "Output shape" below.
- A human can still answer later through the API. That answer becomes a
  regular user message and starts a new run of the session. This is the same
  path `POST /sessions/{id}/messages` already uses.

### Code changes

**`src/agent.rs`**
- Change `AgentTurn::RequestHuman { prompt }` to
  `AgentTurn::RequestHuman { call_id: String, prompt: String }`. Update the doc
  comment: it no longer blocks.
- Update `MockAgent` call sites in tests.

**`src/llm.rs`**
- Keep `call.id` when intercepting `ask_human` and return it in
  `RequestHuman`. We need it so the tool call and tool result form a valid
  pair in the OpenAI message protocol. Today the code pushes a plain
  assistant text message, which loses the pairing.
- Change the `ask_human` tool description to: "...the question is recorded
  and returned to the operator with your final output; no answer will arrive
  during this run, so continue with your recommended defaults."
- The `parallel tool calls` handling stays as it is.

**`src/prompt.rs`**
- Rewrite the "Asking the human" section to describe the asynchronous
  contract. The human does **not** answer during the run. The agent must
  proceed on its defaults and must not wait or call `ask_human` again for the
  same questions. Keep the existing `ask_human` needle in the prompt test.

**`src/approval.rs`**: rewrite as a small, storage-backed module. Rename it to
`src/human.rs`, or keep the file name to keep the diff small.
- Delete `ApprovalBroker`, `PendingApproval`, `wait_for_decision`, the
  `oneshot` plumbing and every `Duration`/timeout reference.
- Delete `HumanDecision::Timeout`.
- New types:
  ```rust
  pub struct HumanInputRequest {
      pub id: i64,                 // BIGSERIAL from Postgres
      pub session_id: String,
      pub call_id: String,
      pub prompt: String,
      pub status: RequestStatus,   // Open | Answered | Dismissed
      pub answer: Option<String>,
      pub created_at: DateTime<Utc>,
      pub answered_at: Option<DateTime<Utc>>,
  }
  ```
- Persistence goes through the store (Phase 2): `insert_human_request`,
  `list_human_requests(session_id)`, `answer_human_request(id, answer)`.

**`src/state.rs`**
- Remove `HarnessState::AwaitingHumanApproval`. The request is handled inside
  the `AwaitingAgent` step, so no state ever waits on a human.
- Compatibility: rows that a pre-migration deployment persisted as
  `AwaitingHumanApproval` do not carry over, because Postgres starts empty and
  nothing is migrated from SQLite (see Phase 2). No serde alias is needed.

**`src/engine.rs`**
- In the `AwaitingAgent` arm, handle `Ok(AgentTurn::RequestHuman { call_id, prompt })` like this:
  1. Push `ChatMessage::assistant_with_tools([ask_human call])`.
  2. `store.insert_human_request(session_id, call_id, prompt)`. Await it,
     because the request is part of the output contract and must not be lost.
     On a DB error, transition to `Failed`.
  3. Push `ChatMessage::tool(call_id, "ask_human", <synthetic "recorded, proceed" result>)`.
  4. `events.publish(HumanInputRequested { request_id, prompt })`.
  5. Return `Some(HarnessState::AwaitingAgent)`.
- Delete the `AwaitingHumanApproval` arm, the `broker` parameter and the
  `approval_timeout` parameter from `run_harness_loop` and `step`. This is a
  good time to bundle the remaining dependencies into a `LoopContext { store,
  agent, tools, events, validator, shutdown }` struct, because the shutdown
  token from Phase 3 would otherwise push the argument count higher again.
- Guard against an agent that keeps asking: cap `ask_human` calls per run
  (for example `MAX_HUMAN_REQUESTS_PER_RUN = 2`, matching the prompt's "at most
  one follow-up"). Past the cap, the synthetic result says "limit reached,
  finish with defaults".

**`src/events.rs`** and **`proto/notifications.proto`**
- Replace `HumanApprovalRequested` / `HumanDecision` with
  `HumanInputRequested { request_id, prompt }` and
  `HumanInputAnswered { request_id, answer }`.
- Update the `kind` list in the proto comment to `human_input_requested` and
  `human_input_answered`. The wire message itself does not change because the
  event travels as JSON, so the proto stays compatible.

**`src/bin/server.rs`**
- Remove `HILTOP_APPROVAL_TIMEOUT_SECS`, `DEFAULT_APPROVAL_TIMEOUT`, the
  `approval_timeout` field and `broker` from `AppState`, and the module docs
  that mention them.
- `GET /sessions/{id}/pending` should return the list of **open**
  `HumanInputRequest`s for the session from the DB: `200` with an array, which
  may be empty. Today it returns 404 when nothing is pending. An empty array is
  better REST, but it changes the API, so callers need to be told.
- `POST /sessions/{id}/decisions` should become
  `POST /sessions/{id}/human-requests/{request_id}/answer` with body
  `{ "answer": "..." }`. Keep `/decisions` as a deprecated alias if any
  callers depend on it. The handler:
  1. Marks the request `Answered` and publishes `HumanInputAnswered`.
  2. Appends a user message to context: `Answer to your earlier question #<id> ("<prompt>"): <answer>`.
  3. If the session is terminal, resets it to `AwaitingAgent` and calls
     `spawn_loop`. This reuses the logic in `post_message`. Factor it into a
     helper.
- Output shape: `result_json` and `SessionView` gain a
  `human_input_requests` field:
  ```json
  {
    "status": "completed",
    "session_id": "...",
    "organization": "...", "user": "...", "entity": "...",
    "files": [ ... ],
    "human_input_requests": [
      { "id": 17, "prompt": "1. Does amount include tax? (default: no) ...",
        "status": "open", "answer": null, "created_at": "..." }
    ],
    "needs_human_review": true
  }
  ```
  `needs_human_review` is `true` when any request is still `open`. Failed and
  in-progress results carry the same array.
- Why not put it in the LLM's final-answer text: `CubeYamlValidator` requires
  the final answer to be exactly a JSON array of files. Adding the requests to
  the **API result envelope** keeps that contract and the validator as they
  are, and still delivers "request appended to output". See the open
  questions if the requests really must go inside the model's answer.
- The gRPC notification sink also gets the `human_input_requested` event, so
  downstream consumers (RabbitMQ bridge) can route questions to people.

### Tests (Phase 1)
- `engine.rs`: replace `human_timeout_lets_the_loop_continue` with
  `human_request_is_recorded_and_loop_continues`. Check that the loop reaches
  `Completed` without waiting, that context has a matching ask_human
  tool-call/tool-result pair, and that one open request is stored.
- Add a cap test: an agent that calls `ask_human` three times still completes,
  and only `MAX` requests are stored.
- `approval.rs` tests: remove the broker tests and add store-level tests for
  insert, list and answer.
- `server.rs`: `result_json` includes `human_input_requests` and
  `needs_human_review`.
- `llm.rs`: `ask_human_interception_maps_to_request_human` checks that
  `call_id` is propagated.

---

## Phase 2: Replace SQLite with external PostgreSQL

### Crate choice

Use **`sqlx`** (0.8) with
`default-features = false, features = ["runtime-tokio", "tls-rustls-ring-webpki", "postgres", "json", "chrono", "migrate", "macros"]`.
- It is async and has its own pool, so the `spawn_blocking` + `Mutex`
  wrapper goes away.
- rustls, not native-tls, which matches the existing reqwest/tonic choice. The
  nix image stays free of OpenSSL.
- `sqlx::migrate!("./migrations")` embeds the migrations at compile time and
  needs **no database at build time**.
- Use the runtime-checked `sqlx::query` / `query_as` functions, **not** the
  `query!` macros. The macros need `DATABASE_URL` or a checked-in `.sqlx/`
  offline cache when compiling, and the nix build sandbox cannot reach a
  database. If compile-time checking is wanted later, add `cargo sqlx prepare`
  output (`.sqlx/`) and set `SQLX_OFFLINE=true` in the nix derivation.
- Add `chrono` (serde feature) for timestamps.

In `Cargo.toml`, remove `rusqlite` and add `sqlx` and `chrono`. Also
`tokio-util` (for `CancellationToken`, Phase 3).

### Schema: `migrations/0001_init.sql`

```sql
CREATE TABLE sessions (
    session_id       TEXT PRIMARY KEY,
    organization     TEXT,
    "user"           TEXT,
    entity           TEXT,
    state            JSONB       NOT NULL,
    state_kind       TEXT        NOT NULL,                -- e.g. 'awaiting_agent', 'completed'
    context_memory   JSONB       NOT NULL,
    version          BIGINT      NOT NULL DEFAULT 0,   -- optimistic concurrency
    lease_owner      TEXT,                              -- pod running the loop
    lease_expires_at TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX sessions_resumable_idx ON sessions (lease_expires_at)
    WHERE state_kind NOT IN ('completed', 'failed');

CREATE TABLE events (
    id         BIGSERIAL PRIMARY KEY,
    session_id TEXT        NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    ts         TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload    JSONB       NOT NULL
);
CREATE INDEX events_session_idx ON events (session_id, id);

CREATE TABLE human_input_requests (
    id          BIGSERIAL PRIMARY KEY,
    session_id  TEXT        NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    call_id     TEXT        NOT NULL,
    prompt      TEXT        NOT NULL,
    status      TEXT        NOT NULL DEFAULT 'open'
                CHECK (status IN ('open','answered','dismissed')),
    answer      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    answered_at TIMESTAMPTZ,
    UNIQUE (session_id, call_id)          -- idempotent if a step is replayed
);
CREATE INDEX human_requests_open_idx ON human_input_requests (session_id) WHERE status = 'open';
```

Notes:
- `HarnessState` is currently externally tagged (`{"Failed":{...}}` /
  `"Completed"`). Rather than changing the serde tagging, store `state_kind`
  next to the JSONB, filled from the existing `Display` impl (the part before
  any `:`). This keeps the Rust enum untouched and is trivially indexable.
- The `events` foreign key means the writer task can only insert events for
  sessions that already exist. That holds today: `create_session` saves before
  spawning. Keep that order.
- No data migration from SQLite. Existing `hiltop.db` files are abandoned.
  If that is not acceptable, see the open questions.

### `src/db.rs` rewrite: `PgStore`

- `DbError`: remove `Sqlite`, `Lock` and `Io`. Add `Sqlx(sqlx::Error)` and
  `Migrate(sqlx::migrate::MigrateError)`. Keep `NotFound`, `Json` and `Task`
  where they still apply. Map `sqlx::Error::RowNotFound` to `NotFound`.
- Construction:
  ```rust
  pub struct DbConfig { url, max_connections, acquire_timeout, connect_retries }
  impl DbPool {
      pub async fn connect(cfg: &DbConfig) -> Result<Self, DbError>; // PgPoolOptions + retry w/ backoff
      pub async fn migrate(&self) -> Result<(), DbError>;            // sqlx::migrate!() — takes a PG advisory lock, safe with N replicas
      pub async fn ping(&self) -> Result<(), DbError>;               // SELECT 1, for /ready
      pub async fn close(&self);                                     // pool.close().await on shutdown
  }
  ```
  Connect with retry, because the DB pod or sidecar may start after hiltop.
  Bound the retry (for example 30 attempts with 1–5 s backoff), then exit
  non-zero so Kubernetes restarts the pod.
- Port the existing API one-to-one, with the same signatures and async
  without `spawn_blocking`:
  `save_state`, `load_session`, `insert_event`, `list_events`.
- New API:
  - `create_session(session, org, user, entity)`: `INSERT ... ON CONFLICT DO NOTHING RETURNING`.
    This removes the load-then-save race in `create_session` when two requests
    arrive for the same entity at once.
  - `insert_human_request`, `list_human_requests`, `answer_human_request` (Phase 1).
  - Lease management (see below): `try_acquire_lease`, `renew_lease`,
    `release_lease`, `list_resumable_sessions`.
- `save_state` should bump `version`, and accept an optional expected version
  for callers that read-modify-write (`post_message`, answer handler).
  Today `post_message` can append a message while a loop for that session is
  running, and the loop's next `save_state` then overwrites it, because the
  loop holds its own copy of `context_memory`. With an external DB and
  several replicas this race gets worse. Minimum fix: when a loop is running,
  push the user message onto an inbox the loop drains. That inbox can be a
  `pending_messages` table, or simply re-checked against the DB by the loop at
  each step via `version`. Simplest fix: return `409 Conflict` from
  `post_message` / answer while a lease is held, and let the client retry when
  the run finishes. Recommendation: start with the 409, because it is small
  and correct.
- `StoredEvent.ts` becomes `DateTime<Utc>`. The API serializes it as RFC 3339
  instead of unix seconds, which is an API change to flag to consumers.
  Alternatively keep `i64` via `EXTRACT(EPOCH FROM ts)::BIGINT`.
- Delete `DbPool::in_memory()`.

### Multi-replica correctness (Kubernetes)

With SQLite, one process owned all state. With Postgres, several pods can
serve the same sessions, and the in-memory `loops: HashMap` only protects
within one pod. Add session **leases**:
- Pod identity: `HILTOP_INSTANCE_ID`, defaulting to `$HOSTNAME`, which is the
  pod name in Kubernetes.
- `spawn_loop` first runs
  `UPDATE sessions SET lease_owner=$me, lease_expires_at=now()+$ttl WHERE session_id=$1 AND (lease_owner IS NULL OR lease_owner=$me OR lease_expires_at < now()) RETURNING version`.
  If no row comes back, another pod is running the session, so do not spawn.
- While running, the loop renews its lease at each transition (inside
  `save_state`'s UPDATE) and from a heartbeat task (TTL `HILTOP_LEASE_TTL_SECS`,
  default 60 s; renew every TTL/3). Long LLM calls (up to 120 s) and Python
  tool runs exceed a single step, so a heartbeat is needed.
- Release the lease (`lease_owner = NULL`) when the loop ends or on graceful
  shutdown (Phase 3).
- **Resumption sweeper:** at startup, and every `HILTOP_RESUME_INTERVAL_SECS`
  (default 30 s), find non-terminal sessions whose lease is NULL or expired,
  try to acquire each, and spawn its loop. A session whose pod was SIGTERMed
  or crashed then continues on a surviving pod. This uses the "resumable from
  `load_session`" property the engine was designed around.
- Cross-replica SSE: the live `broadcast` channel is per-pod. A client
  connected to pod A will not see live events from a loop on pod B. The
  history replay at connect time still covers it. Options, in order of effort:
  1. Accept it (clients reconnect or poll `/result`). This is fine for a
     first cut.
  2. Postgres `LISTEN/NOTIFY` (`sqlx::postgres::PgListener`). The writer task
     runs `NOTIFY hiltop_events, '<event id>'` after each insert, and each pod
     relays to its local broadcast. Recommended follow-up.
  3. Rely on the gRPC/RabbitMQ bridge as the cross-pod bus.

### Engine and testing seam

- `Session::transition_to(&DbPool)` and `run_harness_loop` keep taking the
  store. To keep engine unit tests fast and free of Postgres, introduce a small
  trait:
  ```rust
  #[async_trait] pub trait SessionStore: Send + Sync {
      async fn save_state(...); async fn load_session(...);
      async fn insert_event(...); async fn list_events(...);
      async fn insert_human_request(...); async fn list_human_requests(...); ...
  }
  ```
  `PgStore` implements it for production. A `MemoryStore` (`HashMap` behind a
  `Mutex`, `#[cfg(any(test, feature = "test-store"))]`) implements it for
  engine, events and server unit tests. This is a test double, not a
  persistence option. `EventBus::new` takes an `Arc<dyn SessionStore>`.
- `PgStore` integration tests use `#[sqlx::test(migrations = "./migrations")]`,
  which creates a throwaway database for each test from `DATABASE_URL`. They
  run in the dev shell against the local Postgres from Phase 4. Mark them
  `#[ignore]` unless `DATABASE_URL` is set, or gate them behind a `pg-tests`
  feature, so `cargo test` still works with no database.

### Server configuration

- Remove `HILTOP_DB`.
- Add:
  | Variable | Default | Purpose |
  |---|---|---|
  | `HILTOP_DATABASE_URL` | *(required)* | `postgres://user:pass@host:5432/hiltop?sslmode=require` |
  | `HILTOP_DATABASE_URL_FILE` | — | Kubernetes Secret file fallback, same pattern as `HILTOP_LLM_API_KEY_FILE`. The direct env var wins. |
  | `HILTOP_DB_MAX_CONNECTIONS` | `10` | pool size per pod |
  | `HILTOP_DB_ACQUIRE_TIMEOUT_SECS` | `10` | pool acquire timeout |
  | `HILTOP_DB_MIGRATE` | `true` | run embedded migrations at startup (set `false` if a migration Job owns schema) |
  | `HILTOP_INSTANCE_ID` | `$HOSTNAME` | lease owner identity |
  | `HILTOP_LEASE_TTL_SECS` | `60` | session lease TTL |
- Fail fast with a clear message if neither the URL nor the URL file is set.
- Never log the full URL. Redact the password, for example by logging only
  host and database.
- Add `GET /ready` (readiness probe). It returns 200 when the DB ping succeeds
  and the server is not shutting down, otherwise 503. `/health` stays a pure
  liveness probe and does not touch the DB, so a DB outage does not trigger a
  restart loop.

### Docs and comments to update
- `db.rs`, `events.rs` and `engine.rs` module docs: change "SQLite audit log"
  to Postgres.
- `README.md`: config table, the "SQLite audit log stays the durable record"
  wording, deploy examples (docker run, NixOS oci-container, systemd), and the
  "Next Steps" paragraph about "internal sql database".

---

## Phase 3: Graceful shutdown on SIGTERM

### Signal handling (`server.rs`)

```rust
async fn shutdown_signal() {
    let ctrl_c = async { tokio::signal::ctrl_c().await.expect("ctrl-c handler") };
    #[cfg(unix)]
    let term = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler").recv().await;
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}
```

### Shutdown sequence

A `tokio_util::sync::CancellationToken` (`shutdown`) lives in `AppState` and is
cloned into every loop and SSE stream.

1. **SIGTERM received.** Log it and set an `AtomicBool shutting_down`, so
   `/ready` starts returning 503 and Kubernetes takes the pod out of Service
   endpoints. Optionally wait `HILTOP_SHUTDOWN_DRAIN_DELAY_SECS` (default `5`)
   before going further, because endpoint removal propagates asynchronously.
   The alternative is a `preStop` sleep in the pod spec. Note that the nix
   image has no `sleep` binary, so the in-process delay is the portable option.
2. **Stop accepting work.** `POST /sessions`, `/messages` and answer handlers
   return `503` + `Retry-After` while `shutting_down` is set. Stop the
   resumption sweeper.
3. **Cancel the token.** This has three effects:
   - `axum::serve(listener, app).with_graceful_shutdown(shutdown.clone().cancelled_owned())`
     stops accepting connections and waits for in-flight requests.
   - **SSE streams end.** Inside the `async_stream`, `select!` on
     `shutdown.cancelled()` next to `rx.recv()` and `break`. Without this,
     long-lived SSE connections keep graceful shutdown waiting forever, and
     the pod is SIGKILLed anyway.
   - **Harness loops stop at the next step boundary.** In `run_harness_loop`,
     check `shutdown.is_cancelled()` before each `step`. Also `select!` the
     in-flight step against cancellation. Aborting mid-step is safe because
     the current state was persisted before the step began, so the step
     simply re-runs on resume. Exception: side-effecting tools such as
     `ingest_records` may then run twice; see the open questions. Cancelled
     loops release their lease, so another pod's sweeper picks them up
     immediately instead of waiting for the TTL.
4. **Wait for loops**, bounded by `HILTOP_SHUTDOWN_GRACE_SECS` (default `20`).
   This must be less than the pod's `terminationGracePeriodSeconds`, which is
   30 by default. Keep the loop `JoinHandle`s (already in `loops`), and
   `tokio::time::timeout(grace, join_all(handles))`. After the timeout, `abort()`
   the rest. Their state is already persisted and leases expire after the TTL.
5. **Flush events.** `events.close().await` drains the writer queue into
   Postgres. The method already exists but is never called. Bound this too.
6. **Close the pool.** `db.close().await`.
7. **Drop the `ToolRegistry`.** `PythonExecutor`'s `Drop` kills the Python
   sandbox child. Make the drop explicit so that no orphaned `python3`
   processes remain. As PID 1, hiltop must not leave zombies; the child is
   reaped by `kill` + process exit.
8. Return `Ok(())` from `main`, giving exit code 0.

Overall budget: drain delay (5 s) + loop grace (20 s) + flush/close (≈2 s), which
is under 30 s. Document that operators who raise `HILTOP_SHUTDOWN_GRACE_SECS`
must raise `terminationGracePeriodSeconds` with it.

### Tests (Phase 3)
- Unit: a loop with a slow `MockAgent` (sleeps) returns promptly when the
  token is cancelled, and the session stays in a resumable, non-terminal state.
- Unit: the SSE stream terminates on cancel.
- Integration (dev shell, manual or scripted): start the binary, open an SSE
  connection, start a session, `kill -TERM <pid>`. Check for exit code 0 within
  the grace period, that the lease is released in Postgres, and that the
  session resumes when the binary restarts.
- Optional nix check (Phase 4): a `nixosTest` VM test that runs Postgres and
  the service and sends SIGTERM via `systemctl stop`.

---

## Phase 4: Nix flake (and other build artefacts)

### `flake.nix`: `hiltopSrc`
- Remove the `*.db`, `*.db-wal` and `*.db-shm` filters (no longer relevant).
  They are harmless, so removing them is optional.
- Make sure `migrations/` is included. The filter only excludes `target` and
  `.direnv`, so it is, **but it must be `git add`ed** because flakes only see
  tracked files (the README already warns about this).
- If the `.sqlx/` offline cache is ever adopted, include it and add
  `SQLX_OFFLINE = "true";` to the derivation's `env`.

### `flake.nix`: `hiltopServices` (buildRustPackage)
- `cargoLock.lockFile = ./Cargo.lock;` picks up `sqlx`, `chrono` and
  `tokio-util` automatically. No hash changes are needed.
- The bundled SQLite C build goes away, which slightly shortens builds. No new
  native inputs: sqlx-postgres is pure Rust, and rustls with ring needs only
  the stdenv C compiler, which is already present.
- `doCheck = false` stays. Postgres-backed tests cannot run in the build
  sandbox.

### `flake.nix`: `dockerImages`
- **Remove** `"HILTOP_DB=/data/hiltop.db"` from `config.Env`.
- **Do not** bake `HILTOP_DATABASE_URL`. It contains credentials and must come
  from a Kubernetes Secret at runtime (`env.valueFrom.secretKeyRef` or a
  mounted file via `HILTOP_DATABASE_URL_FILE`).
- **Add** non-secret defaults:
  - `"HILTOP_SHUTDOWN_GRACE_SECS=20"`
  - `"HILTOP_SHUTDOWN_DRAIN_DELAY_SECS=5"`
  - `"HILTOP_DB_MIGRATE=true"`
- **Add** `StopSignal = "SIGTERM";` to `config`. This is the default already,
  but making it explicit documents the contract. Kubernetes always sends
  SIGTERM, but `docker stop` honours `StopSignal`.
- `fakeRootCommands` and `/data`: SQLite no longer needs `/data`, but
  `HILTOP_SANDBOX_DIR=/data/sandbox` and `HILTOP_INGEST_DIR=/data/ingest` still
  use it. Keep the directory, rewrite the comment (drop "cannot create its
  SQLite db"), and note that in Kubernetes `/data` is normally an `emptyDir`.
  It is scratch space, not durable state, now that durability lives in Postgres.
  Consider whether `Volumes."/data"` should remain. It is harmless in
  Kubernetes, and useful for `docker run`.
- `WorkingDir = "/data"` can stay.
- Optionally add `pkgs.tini` (or `dumb-init`) as the entrypoint wrapper to reap
  any zombie grandchildren of the Python sandbox. It is not strictly required
  once hiltop handles SIGTERM itself, so it is a judgement call; see the open
  questions.

### `flake.nix`: dev shell
- Add to `packages`: `pkgs.postgresql_17` (server + `psql`) and
  `pkgs.sqlx-cli` (to create migrations and run `cargo sqlx prepare`).
- Add helper scripts with `pkgs.writeShellScriptBin`. They keep a local
  cluster under `$REPO_ROOT/.direnv/postgres`, which is already gitignored and
  excluded from the nix source:
  - `hiltop-pg-start`: `initdb` on first run (`--auth=trust`, unix socket in
    `$PGDATA`), then `pg_ctl start`, then `createdb hiltop` if it is missing.
  - `hiltop-pg-stop`: `pg_ctl stop`.
- `env` / `shellHook`: export `PGDATA`, `PGHOST=$PGDATA` (socket dir), and
  `DATABASE_URL` / `HILTOP_DATABASE_URL=postgres:///hiltop?host=$PGDATA`
  so that `cargo test` (sqlx::test) and `cargo run` work out of the box.

### `flake.nix`: optional `checks`
- `checks.${system}.integration = pkgs.testers.runNixOSTest { ... }`. One VM
  runs `services.postgresql` and hiltop as a systemd unit pointed at it. The
  test script creates a session, then runs `systemctl stop hiltop` (SIGTERM),
  and asserts a clean exit plus a released lease.
  Only x86_64-linux/aarch64-linux, since `forAllSystems` includes darwin.
  Guard it with `lib.optionalAttrs pkgs.stdenv.isLinux`.

### Non-nix artefacts (keep in sync)
- `Dockerfile`: remove the `HILTOP_DB` env and the SQLite comments. The
  builder no longer needs a C toolchain for bundled SQLite (it still needs
  `protoc`). Add `STOPSIGNAL SIGTERM`. Use exec-form `CMD`; it already is, so
  hiltop is PID 1 and receives the signal.
- `docker-compose.yml`: add a `postgres:17` service with a named volume and
  healthcheck. Set hiltop's `HILTOP_DATABASE_URL=postgres://hiltop:hiltop@postgres:5432/hiltop`
  with `depends_on: { postgres: { condition: service_healthy } }`. Remove
  `HILTOP_DB`. Add `stop_grace_period: 30s`.
- `.dockerignore`: the `*.db` lines can go.
- `README.md`: rewrite the configuration table, add a "Kubernetes" deploy
  section (Secret for the DB URL, readiness and liveness probes on `/ready`
  and `/health`, `terminationGracePeriodSeconds: 30`, `/data` as `emptyDir`,
  replicas > 1 supported via leases), and update the NixOS examples:
  `services.postgresql` for the systemd example, and the oci-container example
  with `HILTOP_DATABASE_URL_FILE`.

---

## Suggested commit sequence

1. `refactor: SessionStore trait + MemoryStore test double` (still SQLite behind the trait; no behaviour change).
2. `feat: non-blocking ask_human; drop HILTOP_APPROVAL_TIMEOUT_SECS` (Phase 1, using MemoryStore and SQLite).
3. `feat: Postgres store via sqlx; remove rusqlite/HILTOP_DB` (Phase 2 core: migrations, PgStore, config, /ready).
4. `feat: session leases + resumption sweeper` (Phase 2, multi-replica).
5. `feat: graceful SIGTERM shutdown` (Phase 3).
6. `build: flake/docker/compose/README for Postgres + shutdown` (Phase 4). Parts of this can land with 3 so that every commit builds under `nix build`.

Verification at each step: `cargo clippy --all-targets`, `cargo test` (with
`hiltop-pg-start` for the Postgres tests), `nix build .#dockerImage`, and
`docker load < result` + a compose smoke test.

---

## Open questions / decisions to confirm

1. **Where exactly are requests "appended to output"?** This plan puts them in
   the API result envelope (`human_input_requests`, `needs_human_review`) and
   the event stream. That keeps the strict JSON-array final answer and its
   validator unchanged. If they must sit inside the agent's final answer
   instead, the validator and output contract need an extra element or a
   wrapping object.
  
   [LKG]: In the API result envelope is perfect.
  
2. **Should a later human answer restart the session automatically?** This
   plan says yes, reusing the `post_message` path. The alternative is to store
   the answer only for the next explicit run.

   [LKG]: Yes, we should get the context from the postgres SQL database based
   the sessionID, I guess, and only do the necessary work, no more using the
   state machine design to our advantage.
  
3. **Existing SQLite data:** discard it (assumed here), or write a one-off
   `hiltop-migrate-sqlite` tool?

   [LKG]: Discard it!
  
4. **Multiple replicas:** are more than one replica planned? If not, leases and
   the sweeper could be deferred, though they also matter for rolling updates,
   where old and new pods overlap.

   [LKG]: there will be at least 2 replicas.
  
5. **Live SSE across pods:** is per-pod live streaming plus history replay
   enough for now, or should `LISTEN/NOTIFY` be in scope?

   [LKG]: No need for LISTEN/NOTIFY now.
  
6. **Side-effecting tools on replay:** `ingest_records` could run twice if a
   pod is killed mid-step. Is that acceptable, or should tool calls be made
   idempotent by `tool_call_id`?

   [LKG]: It the app doesn't need to actually save files anymore, that will
   be handled by the caller. You can leave it as a unused environment variable.
  
7. **Schema ownership:** should the service migrate the DB on startup (the
   default here), or will a separate Job or DBA own migrations
   (`HILTOP_DB_MIGRATE=false`)?

  [LKG]: separate service. No need to worry about it.
   
8. **API compatibility:** the `/pending` response shape changes (200 + array
   instead of 404), `/decisions` becomes `/human-requests/{id}/answer`, and
   event `ts` becomes RFC 3339. Are there external callers to coordinate with?

  [LKG]: not yet. You are free to define the behaviour.
    
9. **Init process:** add `tini` to the image, or rely on hiltop as PID 1?
  [LKG]: it will run in a docker container. What do you suggest? Do what you
   think is best.
