-- hiltop schema. This file is the contract between hiltop-service and
-- whatever owns schema migrations in a deployment (a separate migration
-- service/job by default). hiltop only applies it itself when started with
-- HILTOP_DB_MIGRATE=true (dev shell, docker-compose) and in `#[sqlx::test]`.

-- One row per session. `state`/`context_memory` are the harness state
-- machine's durable snapshot (serde JSON of HarnessState / Vec<ChatMessage>);
-- every transition rewrites them, so any replica can resume a session from
-- here. Only the current lease holder may write them.
CREATE TABLE sessions (
    session_id       TEXT        PRIMARY KEY,
    organization_id  TEXT,
    user_id          TEXT,
    entity_id        TEXT,
    state            JSONB       NOT NULL,
    -- Denormalized variant name of `state` (e.g. 'awaiting_agent',
    -- 'completed'), so SQL can filter without parsing serde's enum tagging.
    state_kind       TEXT        NOT NULL,
    context_memory   JSONB       NOT NULL,
    -- Replica currently running this session's harness loop, and until when
    -- that claim is valid (renewed by a heartbeat). NULL/expired = free.
    lease_owner      TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Resumption sweeper: non-terminal sessions whose lease is free/expired.
CREATE INDEX sessions_resumable_idx ON sessions (lease_expires_at)
    WHERE state_kind NOT IN ('completed', 'failed');

-- Ordered audit log of HarnessEvents (serde-tagged JSON, see src/events.rs).
-- Replayed to SSE clients on connect.
CREATE TABLE events (
    id         BIGSERIAL   PRIMARY KEY,
    session_id TEXT        NOT NULL REFERENCES sessions (session_id) ON DELETE CASCADE,
    ts         TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload    JSONB       NOT NULL
);
CREATE INDEX events_session_idx ON events (session_id, id);

-- Questions the agent raised via `ask_human`. Recorded without blocking the
-- loop and returned with the session's result; a later answer is delivered
-- through `inbox_messages` and resumes the session.
CREATE TABLE human_input_requests (
    id          BIGSERIAL   PRIMARY KEY,
    session_id  TEXT        NOT NULL REFERENCES sessions (session_id) ON DELETE CASCADE,
    call_id     TEXT        NOT NULL,
    prompt      TEXT        NOT NULL,
    status      TEXT        NOT NULL DEFAULT 'open'
                CHECK (status IN ('open', 'answered', 'dismissed')),
    answer      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    answered_at TIMESTAMPTZ,
    -- Idempotent if a step is replayed after a crash/shutdown.
    UNIQUE (session_id, call_id)
);
CREATE INDEX human_input_requests_session_idx ON human_input_requests (session_id, id);

-- User messages (incl. formatted human answers) waiting to be appended to a
-- session's context. Writers never touch `sessions.context_memory` directly:
-- only the lease holder drains this inbox (atomically with the context
-- update), so concurrent API calls can't clobber a running loop's context.
CREATE TABLE inbox_messages (
    id           BIGSERIAL   PRIMARY KEY,
    session_id   TEXT        NOT NULL REFERENCES sessions (session_id) ON DELETE CASCADE,
    content      TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);
CREATE INDEX inbox_messages_pending_idx ON inbox_messages (session_id, id)
    WHERE delivered_at IS NULL;
