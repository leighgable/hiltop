//! PostgreSQL-backed [`SessionStore`] (via sqlx).
//!
//! The database is external and shared by every replica: sessions, session
//! ids, harness state + context memory, the event audit log, human-input
//! requests and the per-session inbox all live there (schema:
//! `migrations/0001_init.sql`). Nothing is kept on local disk.
//!
//! Only runtime-checked `sqlx::query*` functions are used, so compiling needs
//! no database (the nix build sandbox has none).

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use sqlx::{Row, types::Json};

use crate::chat::ChatMessage;
use crate::draft::DraftFile;
use crate::events::HarnessEvent;
use crate::human::{HumanInputRequest, RequestStatus, answer_message};
use crate::state::{HarnessState, Session};
use crate::store::{DbError, SessionMeta, SessionStore, StoredDraft, StoredEvent, apply_inbox};

/// Connection settings, typically from the environment (see `server.rs`).
#[derive(Debug, Clone)]
pub struct DbConfig {
    pub url: String,
    pub max_connections: u32,
    pub acquire_timeout: Duration,
    /// Connection attempts at startup before giving up (the DB may come up
    /// after hiltop).
    pub connect_attempts: u32,
    /// Session lease TTL (see [`SessionStore::try_acquire_lease`]).
    pub lease_ttl: Duration,
}

impl DbConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 10,
            acquire_timeout: Duration::from_secs(10),
            connect_attempts: 30,
            lease_ttl: Duration::from_secs(60),
        }
    }
}

/// `postgres://user:secret@host/db` → `postgres://user:***@host/db`, for logs.
pub fn redact_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://").map(|i| i + 3) else {
        return url.to_string();
    };
    let rest = &url[scheme_end..];
    let Some(at) = rest.rfind('@') else {
        return url.to_string();
    };
    let userinfo = &rest[..at];
    match userinfo.find(':') {
        Some(colon) => format!(
            "{}{}:***{}",
            &url[..scheme_end],
            &userinfo[..colon],
            &rest[at..]
        ),
        None => url.to_string(),
    }
}

#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
    lease_ttl_secs: f64,
}

impl PgStore {
    /// Connect (with bounded retry/backoff) and build the pool.
    pub async fn connect(config: &DbConfig) -> Result<Self, DbError> {
        let options = PgConnectOptions::from_str(&config.url)
            .map_err(|e| DbError::Config(format!("invalid database URL: {e}")))?;
        let attempts = config.connect_attempts.max(1);
        let mut attempt = 0;
        let pool = loop {
            attempt += 1;
            match PgPoolOptions::new()
                .max_connections(config.max_connections)
                .acquire_timeout(config.acquire_timeout)
                .connect_with(options.clone())
                .await
            {
                Ok(pool) => break pool,
                Err(e) if attempt < attempts => {
                    let backoff = Duration::from_secs(u64::from(attempt.min(5)));
                    eprintln!(
                        "database: connect attempt {attempt}/{attempts} failed: {e}; retrying in {}s",
                        backoff.as_secs()
                    );
                    tokio::time::sleep(backoff).await;
                }
                Err(e) => return Err(e.into()),
            }
        };
        Ok(Self::from_pool(pool, config.lease_ttl))
    }

    pub fn from_pool(pool: PgPool, lease_ttl: Duration) -> Self {
        Self {
            pool,
            lease_ttl_secs: lease_ttl.as_secs_f64(),
        }
    }

    /// Apply `migrations/` (embedded at compile time). Opt-in: schema is
    /// normally owned by a separate migration service. Takes a Postgres
    /// advisory lock, so concurrent replicas are safe.
    pub async fn migrate(&self) -> Result<(), DbError> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    async fn session_exists(&self, session_id: &str) -> Result<bool, DbError> {
        Ok(sqlx::query("SELECT 1 FROM sessions WHERE session_id = $1")
            .bind(session_id)
            .fetch_optional(&self.pool)
            .await?
            .is_some())
    }
}

/// Column list for `human_input_requests` rows (a macro so the SQL stays a
/// `&'static str` via `concat!` — sqlx 0.9 rejects runtime-built SQL).
macro_rules! request_columns {
    () => {
        "id, session_id, call_id, prompt, status, answer, created_at, answered_at"
    };
}

fn request_from_row(row: &PgRow) -> Result<HumanInputRequest, DbError> {
    let status: String = row.try_get("status")?;
    Ok(HumanInputRequest {
        id: row.try_get("id")?,
        session_id: row.try_get("session_id")?,
        call_id: row.try_get("call_id")?,
        prompt: row.try_get("prompt")?,
        status: RequestStatus::parse(&status)
            .ok_or_else(|| DbError::Conflict(format!("unknown request status {status:?}")))?,
        answer: row.try_get("answer")?,
        created_at: row.try_get::<DateTime<Utc>, _>("created_at")?,
        answered_at: row.try_get::<Option<DateTime<Utc>>, _>("answered_at")?,
    })
}

#[async_trait]
impl SessionStore for PgStore {
    async fn ping(&self) -> Result<(), DbError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    async fn create_session(&self, session: &Session, meta: &SessionMeta) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "INSERT INTO sessions
                 (session_id, organization_id, user_id, entity_id,
                  state, state_kind, context_memory)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (session_id) DO NOTHING",
        )
        .bind(&session.session_id)
        .bind(&meta.organization)
        .bind(&meta.user)
        .bind(&meta.entity)
        .bind(Json(&session.current_state))
        .bind(session.current_state.kind())
        .bind(Json(&session.context_memory))
        .execute(&mut *tx)
        .await?;
        let created = result.rows_affected() == 1;
        // The initial draft is recorded with the session, or not at all.
        if created && !meta.draft.is_empty() {
            sqlx::query("INSERT INTO session_drafts (session_id, files) VALUES ($1, $2)")
                .bind(&session.session_id)
                .bind(Json(&meta.draft))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(created)
    }

    async fn load_session(&self, session_id: &str) -> Result<Session, DbError> {
        let row = sqlx::query("SELECT state, context_memory FROM sessions WHERE session_id = $1")
            .bind(session_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DbError::NotFound(session_id.to_string()))?;
        let state: Value = row.try_get("state")?;
        let context: Value = row.try_get("context_memory")?;
        Ok(Session {
            session_id: session_id.to_string(),
            current_state: serde_json::from_value(state)?,
            context_memory: serde_json::from_value(context)?,
        })
    }

    async fn save_state(
        &self,
        session_id: &str,
        owner: &str,
        state: &HarnessState,
        context_memory: &[ChatMessage],
    ) -> Result<(), DbError> {
        let result = sqlx::query(
            "UPDATE sessions
                SET state = $3, state_kind = $4, context_memory = $5,
                    updated_at = now(),
                    lease_expires_at = now() + make_interval(secs => $6)
              WHERE session_id = $1 AND lease_owner = $2",
        )
        .bind(session_id)
        .bind(owner)
        .bind(Json(state))
        .bind(state.kind())
        .bind(Json(context_memory))
        .bind(self.lease_ttl_secs)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() == 1 {
            Ok(())
        } else if self.session_exists(session_id).await? {
            Err(DbError::LeaseLost(session_id.to_string()))
        } else {
            Err(DbError::NotFound(session_id.to_string()))
        }
    }

    async fn try_acquire_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE sessions
                SET lease_owner = $2,
                    lease_expires_at = now() + make_interval(secs => $3)
              WHERE session_id = $1
                AND (lease_owner IS NULL OR lease_owner = $2
                     OR lease_expires_at IS NULL OR lease_expires_at < now())",
        )
        .bind(session_id)
        .bind(owner)
        .bind(self.lease_ttl_secs)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() == 1 {
            Ok(true)
        } else if self.session_exists(session_id).await? {
            Ok(false)
        } else {
            Err(DbError::NotFound(session_id.to_string()))
        }
    }

    async fn renew_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE sessions
                SET lease_expires_at = now() + make_interval(secs => $3)
              WHERE session_id = $1 AND lease_owner = $2",
        )
        .bind(session_id)
        .bind(owner)
        .bind(self.lease_ttl_secs)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn release_lease(&self, session_id: &str, owner: &str) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE sessions SET lease_owner = NULL, lease_expires_at = NULL
              WHERE session_id = $1 AND lease_owner = $2",
        )
        .bind(session_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn release_all_leases(&self, owner: &str) -> Result<u64, DbError> {
        let result = sqlx::query(
            "UPDATE sessions SET lease_owner = NULL, lease_expires_at = NULL
              WHERE lease_owner = $1",
        )
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn list_resumable_sessions(&self, limit: i64) -> Result<Vec<String>, DbError> {
        let rows = sqlx::query(
            "SELECT s.session_id FROM sessions s
              WHERE (s.lease_owner IS NULL OR s.lease_expires_at IS NULL
                     OR s.lease_expires_at < now())
                AND (s.state_kind NOT IN ('completed', 'failed')
                     OR EXISTS (SELECT 1 FROM inbox_messages m
                                 WHERE m.session_id = s.session_id
                                   AND m.delivered_at IS NULL))
              ORDER BY s.updated_at
              LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| r.try_get("session_id").map_err(DbError::from))
            .collect()
    }

    async fn insert_event(&self, session_id: &str, event: &HarnessEvent) -> Result<(), DbError> {
        sqlx::query("INSERT INTO events (session_id, payload) VALUES ($1, $2)")
            .bind(session_id)
            .bind(Json(event))
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn list_events(&self, session_id: &str) -> Result<Vec<StoredEvent>, DbError> {
        let rows =
            sqlx::query("SELECT id, ts, payload FROM events WHERE session_id = $1 ORDER BY id ASC")
                .bind(session_id)
                .fetch_all(&self.pool)
                .await?;
        rows.iter()
            .map(|row| {
                let payload: Value = row.try_get("payload")?;
                Ok(StoredEvent {
                    id: row.try_get("id")?,
                    session_id: session_id.to_string(),
                    ts: row.try_get("ts")?,
                    event: serde_json::from_value(payload)?,
                })
            })
            .collect()
    }

    async fn insert_human_request(
        &self,
        session_id: &str,
        call_id: &str,
        prompt: &str,
    ) -> Result<HumanInputRequest, DbError> {
        // DO UPDATE (a no-op) rather than DO NOTHING so RETURNING yields the
        // existing row when a replayed step re-inserts the same call.
        let row = sqlx::query(concat!(
            "INSERT INTO human_input_requests (session_id, call_id, prompt)
             VALUES ($1, $2, $3)
             ON CONFLICT (session_id, call_id)
                 DO UPDATE SET prompt = human_input_requests.prompt
             RETURNING ",
            request_columns!()
        ))
        .bind(session_id)
        .bind(call_id)
        .bind(prompt)
        .fetch_one(&self.pool)
        .await?;
        request_from_row(&row)
    }

    async fn list_human_requests(
        &self,
        session_id: &str,
    ) -> Result<Vec<HumanInputRequest>, DbError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            request_columns!(),
            " FROM human_input_requests WHERE session_id = $1 ORDER BY id ASC"
        ))
        .bind(session_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(request_from_row).collect()
    }

    async fn answer_human_request(
        &self,
        session_id: &str,
        request_id: i64,
        answer: &str,
    ) -> Result<HumanInputRequest, DbError> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(concat!(
            "UPDATE human_input_requests
                SET status = 'answered', answer = $3, answered_at = now()
              WHERE session_id = $1 AND id = $2 AND status = 'open'
             RETURNING ",
            request_columns!()
        ))
        .bind(session_id)
        .bind(request_id)
        .bind(answer)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT status FROM human_input_requests WHERE session_id = $1 AND id = $2",
            )
            .bind(session_id)
            .bind(request_id)
            .fetch_optional(&mut *tx)
            .await?;
            return Err(match status {
                Some(status) => DbError::Conflict(format!("request {request_id} is {status}")),
                None => DbError::NotFound(format!("request {request_id}")),
            });
        };
        let request = request_from_row(&row)?;

        sqlx::query("INSERT INTO inbox_messages (session_id, content) VALUES ($1, $2)")
            .bind(session_id)
            .bind(answer_message(request.id, &request.prompt, answer))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(request)
    }

    async fn enqueue_message(&self, session_id: &str, content: &str) -> Result<i64, DbError> {
        let id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO inbox_messages (session_id, content)
             SELECT session_id, $2 FROM sessions WHERE session_id = $1
             RETURNING id",
        )
        .bind(session_id)
        .bind(content)
        .fetch_optional(&self.pool)
        .await?;
        id.ok_or_else(|| DbError::NotFound(session_id.to_string()))
    }

    async fn enqueue_draft(
        &self,
        session_id: &str,
        files: &[DraftFile],
        message: &str,
    ) -> Result<i64, DbError> {
        let mut tx = self.pool.begin().await?;
        let draft_id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO session_drafts (session_id, files)
             SELECT session_id, $2 FROM sessions WHERE session_id = $1
             RETURNING id",
        )
        .bind(session_id)
        .bind(Json(files))
        .fetch_optional(&mut *tx)
        .await?;
        let draft_id = draft_id.ok_or_else(|| DbError::NotFound(session_id.to_string()))?;
        sqlx::query("INSERT INTO inbox_messages (session_id, content) VALUES ($1, $2)")
            .bind(session_id)
            .bind(message)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(draft_id)
    }

    async fn list_drafts(&self, session_id: &str) -> Result<Vec<StoredDraft>, DbError> {
        let rows = sqlx::query(
            "SELECT id, files, created_at FROM session_drafts
              WHERE session_id = $1 ORDER BY id ASC",
        )
        .bind(session_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let files: Value = row.try_get("files")?;
                Ok(StoredDraft {
                    id: row.try_get("id")?,
                    session_id: session_id.to_string(),
                    files: serde_json::from_value(files)?,
                    created_at: row.try_get("created_at")?,
                })
            })
            .collect()
    }

    async fn deliver_inbox(&self, session: &mut Session, owner: &str) -> Result<usize, DbError> {
        let mut tx = self.pool.begin().await?;

        // Lock the session row first (and verify the lease) so concurrent
        // deliveries serialize and a lost lease aborts before any change.
        let held: Option<bool> = sqlx::query_scalar(
            "SELECT lease_owner IS NOT DISTINCT FROM $2
               FROM sessions WHERE session_id = $1 FOR UPDATE",
        )
        .bind(&session.session_id)
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?;
        match held {
            None => return Err(DbError::NotFound(session.session_id.clone())),
            Some(false) => return Err(DbError::LeaseLost(session.session_id.clone())),
            Some(true) => {}
        }

        let rows = sqlx::query(
            "SELECT id, content FROM inbox_messages
              WHERE session_id = $1 AND delivered_at IS NULL
              ORDER BY id ASC FOR UPDATE",
        )
        .bind(&session.session_id)
        .fetch_all(&mut *tx)
        .await?;
        if rows.is_empty() {
            return Ok(0);
        }
        let mut ids = Vec::with_capacity(rows.len());
        let mut messages = Vec::with_capacity(rows.len());
        for row in &rows {
            ids.push(row.try_get::<i64, _>("id")?);
            messages.push(row.try_get::<String, _>("content")?);
        }

        let next = apply_inbox(session, &messages);
        sqlx::query(
            "UPDATE sessions
                SET state = $2, state_kind = $3, context_memory = $4,
                    updated_at = now(),
                    lease_expires_at = now() + make_interval(secs => $5)
              WHERE session_id = $1",
        )
        .bind(&session.session_id)
        .bind(Json(&next.current_state))
        .bind(next.current_state.kind())
        .bind(Json(&next.context_memory))
        .bind(self.lease_ttl_secs)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE inbox_messages SET delivered_at = now() WHERE id = ANY($1)")
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;

        *session = next;
        Ok(messages.len())
    }

    async fn close(&self) {
        self.pool.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_passwords_only() {
        assert_eq!(
            redact_url("postgres://hiltop:s3cr3t@db:5432/hiltop?sslmode=require"),
            "postgres://hiltop:***@db:5432/hiltop?sslmode=require"
        );
        assert_eq!(
            redact_url("postgres://hiltop@db/hiltop"),
            "postgres://hiltop@db/hiltop"
        );
        assert_eq!(
            redact_url("postgres:///hiltop?host=/tmp"),
            "postgres:///hiltop?host=/tmp"
        );
    }
}
