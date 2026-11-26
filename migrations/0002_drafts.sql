-- Caller-supplied draft Cube YAML (see src/draft.rs). One row per draft
-- received: the initial one (with session creation) and any later revisions
-- (queued on the session's inbox). Kept for provenance; the agent sees the
-- draft through the session's context.
CREATE TABLE session_drafts (
    id         BIGSERIAL   PRIMARY KEY,
    session_id TEXT        NOT NULL REFERENCES sessions (session_id) ON DELETE CASCADE,
    -- JSON array of {"file_name": ..., "yaml": ...}.
    files      JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX session_drafts_session_idx ON session_drafts (session_id, id);
