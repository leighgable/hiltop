//! SQLite-backed persistence (via rusqlite).
//!
//! Two tables:
//! - `sessions` — the durability anchor: harness state + context memory are
//!   saved on every transition, *awaited* by the loop, so a crashed process
//!   can resume via [`DbPool::load_session`].
//! - `events` — the notification/audit log: written asynchronously by the
//!   [`crate::events::EventBus`] writer task, so the state machine never
//!   blocks on it. A UI can catch up on missed events by reading this table.
//!
//! The connection lives behind a `Mutex` and blocking calls run on the
//! blocking thread pool (rusqlite is synchronous).

use std::error::Error;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, params};

use crate::chat::ChatMessage;
use crate::events::HarnessEvent;
use crate::state::{HarnessState, Session};

#[derive(Debug)]
pub enum DbError {
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    Io(std::io::Error),
    Lock,
    NotFound(String),
    Task(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::Sqlite(e) => write!(f, "sqlite error: {e}"),
            DbError::Json(e) => write!(f, "serialization error: {e}"),
            DbError::Io(e) => write!(f, "io error: {e}"),
            DbError::Lock => write!(f, "database lock poisoned"),
            DbError::NotFound(id) => write!(f, "session `{id}` not found"),
            DbError::Task(e) => write!(f, "database task failed: {e}"),
        }
    }
}

impl Error for DbError {}

impl From<std::io::Error> for DbError {
    fn from(e: std::io::Error) -> Self {
        DbError::Io(e)
    }
}

impl From<rusqlite::Error> for DbError {
    fn from(e: rusqlite::Error) -> Self {
        DbError::Sqlite(e)
    }
}

impl From<serde_json::Error> for DbError {
    fn from(e: serde_json::Error) -> Self {
        DbError::Json(e)
    }
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sessions (
    session_id     TEXT PRIMARY KEY,
    state          TEXT NOT NULL,
    context_memory TEXT NOT NULL,
    updated_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    ts         INTEGER NOT NULL,
    payload    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_session ON events (session_id, id);
";

#[derive(Clone)]
pub struct DbPool {
    conn: Arc<Mutex<Connection>>,
}

impl DbPool {
    /// Open (and initialize, if new) a SQLite database at `path`.
    /// Missing parent directories are created (e.g. a fresh `/data` volume).
    pub fn new(path: impl AsRef<Path>) -> Result<Self, DbError> {
        if let Some(parent) = path.as_ref().parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// In-memory database (tests, scratch sessions). Not resumable across
    /// processes, obviously.
    pub fn in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Save session state + context. Awaited by the harness loop on every
    /// transition — this is what makes the loop resumable.
    pub async fn save_state(
        &self,
        session_id: &str,
        state: &HarnessState,
        context_memory: &[ChatMessage],
    ) -> Result<(), DbError> {
        let state = serde_json::to_string(state)?;
        let context = serde_json::to_string(context_memory)?;
        let now = unix_now();
        let conn = self.conn.clone();
        let session_id = session_id.to_string();

        tokio::task::spawn_blocking(move || {
            conn.lock()
                .map_err(|_| DbError::Lock)?
                .execute(
                    "INSERT INTO sessions (session_id, state, context_memory, updated_at)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(session_id) DO UPDATE SET
                         state = excluded.state,
                         context_memory = excluded.context_memory,
                         updated_at = excluded.updated_at",
                    params![session_id, state, context, now],
                )?;
            Ok(())
        })
        .await
        .map_err(|e| DbError::Task(e.to_string()))?
    }

    /// Load a previously saved session (resumption point after a crash).
    pub async fn load_session(&self, session_id: &str) -> Result<Session, DbError> {
        let conn = self.conn.clone();
        let session_id = session_id.to_string();

        let sid = session_id.clone();
        let row = tokio::task::spawn_blocking(move || -> Result<(String, String), DbError> {
            let row = conn
                .lock()
                .map_err(|_| DbError::Lock)?
                .query_row(
                    "SELECT state, context_memory FROM sessions WHERE session_id = ?1",
                    params![sid.clone()],
                    |row| {
                        let state: String = row.get(0)?;
                        let context: String = row.get(1)?;
                        Ok((state, context))
                    },
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => DbError::NotFound(sid),
                    other => DbError::Sqlite(other),
                })?;
            Ok(row)
        })
        .await
        .map_err(|e| DbError::Task(e.to_string()))??;

        Ok(Session {
            session_id,
            current_state: serde_json::from_str(&row.0)?,
            context_memory: serde_json::from_str(&row.1)?,
        })
    }

    /// Append one event to the audit log. Called by the EventBus writer
    /// task — the state machine itself never awaits this.
    pub async fn insert_event(
        &self,
        session_id: &str,
        event: &HarnessEvent,
    ) -> Result<(), DbError> {
        let payload = serde_json::to_string(event)?;
        let now = unix_now();
        let conn = self.conn.clone();
        let session_id = session_id.to_string();

        tokio::task::spawn_blocking(move || {
            conn.lock().map_err(|_| DbError::Lock)?.execute(
                "INSERT INTO events (session_id, ts, payload) VALUES (?1, ?2, ?3)",
                params![session_id, now, payload],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| DbError::Task(e.to_string()))?
    }

    /// Ordered event history for a session (UI catch-up after reconnect).
    pub async fn list_events(&self, session_id: &str) -> Result<Vec<StoredEvent>, DbError> {
        let conn = self.conn.clone();
        let session_id = session_id.to_string();

        let sid = session_id.clone();
        let rows = tokio::task::spawn_blocking(
            move || -> Result<Vec<(i64, i64, String)>, DbError> {
                let rows = conn
                    .lock()
                    .map_err(|_| DbError::Lock)?
                    .prepare(
                        "SELECT id, ts, payload FROM events
                         WHERE session_id = ?1 ORDER BY id ASC",
                    )?
                    .query_map(params![sid], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, rusqlite::Error>>()
                    .map_err(DbError::Sqlite)?;
                Ok(rows)
            },
        )
        .await
        .map_err(|e| DbError::Task(e.to_string()))??;

        rows.into_iter()
            .map(|(id, ts, payload)| {
                Ok(StoredEvent {
                    id,
                    session_id: session_id.clone(),
                    ts,
                    event: serde_json::from_str(&payload)?,
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StoredEvent {
    pub id: i64,
    pub session_id: String,
    pub ts: i64,
    pub event: HarnessEvent,
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::HarnessEvent;

    #[tokio::test]
    async fn session_roundtrip_and_events() {
        let db = DbPool::in_memory().unwrap();

        let mut session = Session::new("s1");
        db.save_state("s1", &session.current_state, &session.context_memory)
            .await
            .unwrap();
        session.context_memory.push(ChatMessage::user("hi"));
        session.current_state = HarnessState::AwaitingAgent;
        db.save_state("s1", &session.current_state, &session.context_memory)
            .await
            .unwrap();

        let loaded = db.load_session("s1").await.unwrap();
        assert_eq!(loaded.current_state, HarnessState::AwaitingAgent);
        assert_eq!(loaded.context_memory.len(), 1);

        db.insert_event("s1", &HarnessEvent::StateChanged {
            from: HarnessState::Initialized,
            to: HarnessState::AwaitingAgent,
        })
        .await
        .unwrap();

        let events = db.list_events("s1").await.unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].event, HarnessEvent::StateChanged { .. }));

        // Missing session is a typed error, not a panic.
        assert!(matches!(
            db.load_session("nope").await,
            Err(DbError::NotFound(_))
        ));
    }
}
