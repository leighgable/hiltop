//! Persistence abstraction for all harness state.
//!
//! [`SessionStore`] is what the engine, the event writer, the session runner
//! and the HTTP handlers talk to. Production uses
//! [`crate::db::PgStore`] (external PostgreSQL, shared by all replicas);
//! [`MemoryStore`] is an in-process test double with the same semantics
//! (leases included). It is *not* a persistence option for deployments.
//!
//! Concurrency model (multi-replica):
//! - a session's `state`/`context_memory` are only ever written by the
//!   current **lease holder** (the replica running its harness loop);
//! - everyone else (API handlers on any replica) only appends to the
//!   session's **inbox**; the lease holder drains it into the context
//!   atomically ([`SessionStore::deliver_inbox`]).

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::chat::ChatMessage;
use crate::draft::DraftFile;
use crate::events::HarnessEvent;
use crate::human::{HumanInputRequest, RequestStatus, answer_message};
use crate::state::{HarnessState, Session};

#[derive(Debug)]
pub enum DbError {
    Sqlx(sqlx::Error),
    Migrate(sqlx::migrate::MigrateError),
    Json(serde_json::Error),
    /// Session (or request) not found; carries the id.
    NotFound(String),
    /// This replica no longer holds the session's lease; carries the id.
    LeaseLost(String),
    /// State conflict, e.g. answering an already-answered request.
    Conflict(String),
    Config(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::Sqlx(e) => write!(f, "database error: {e}"),
            DbError::Migrate(e) => write!(f, "migration error: {e}"),
            DbError::Json(e) => write!(f, "serialization error: {e}"),
            DbError::NotFound(id) => write!(f, "`{id}` not found"),
            DbError::LeaseLost(id) => write!(f, "lease on session `{id}` lost"),
            DbError::Conflict(msg) => write!(f, "conflict: {msg}"),
            DbError::Config(msg) => write!(f, "database configuration: {msg}"),
        }
    }
}

impl Error for DbError {}

impl From<sqlx::Error> for DbError {
    fn from(e: sqlx::Error) -> Self {
        DbError::Sqlx(e)
    }
}

impl From<sqlx::migrate::MigrateError> for DbError {
    fn from(e: sqlx::migrate::MigrateError) -> Self {
        DbError::Migrate(e)
    }
}

impl From<serde_json::Error> for DbError {
    fn from(e: serde_json::Error) -> Self {
        DbError::Json(e)
    }
}

/// Caller-supplied inputs stored with a new session: the datasource URI
/// triple and an optional initial draft (recorded in `session_drafts` in
/// the same transaction as the session row).
#[derive(Debug, Clone, Default)]
pub struct SessionMeta {
    pub organization: Option<String>,
    pub user: Option<String>,
    pub entity: Option<String>,
    pub draft: Vec<DraftFile>,
}

/// A recorded caller-supplied draft.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredDraft {
    pub id: i64,
    pub session_id: String,
    pub files: Vec<DraftFile>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub id: i64,
    pub session_id: String,
    pub ts: DateTime<Utc>,
    pub event: HarnessEvent,
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    /// Cheap connectivity check (readiness probe).
    async fn ping(&self) -> Result<(), DbError>;

    /// Insert a new session (no lease). Returns `false` if the id already
    /// exists (nothing is changed then).
    async fn create_session(&self, session: &Session, meta: &SessionMeta) -> Result<bool, DbError>;

    async fn load_session(&self, session_id: &str) -> Result<Session, DbError>;

    /// Persist state + context and renew the lease. Fails with
    /// [`DbError::LeaseLost`] unless `owner` holds the session's lease.
    async fn save_state(
        &self,
        session_id: &str,
        owner: &str,
        state: &HarnessState,
        context_memory: &[ChatMessage],
    ) -> Result<(), DbError>;

    /// Claim the session for `owner` if its lease is free, expired, or
    /// already `owner`'s. `Ok(false)` = another replica holds it.
    async fn try_acquire_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError>;

    /// Extend `owner`'s lease. `Ok(false)` = lease lost.
    async fn renew_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError>;

    /// Release `owner`'s lease (no-op if not held).
    async fn release_lease(&self, session_id: &str, owner: &str) -> Result<(), DbError>;

    /// Release every lease `owner` holds (end of graceful shutdown).
    async fn release_all_leases(&self, owner: &str) -> Result<u64, DbError>;

    /// Sessions that need a loop but have none: free/expired lease and either
    /// non-terminal or with undelivered inbox messages. Oldest first.
    async fn list_resumable_sessions(&self, limit: i64) -> Result<Vec<String>, DbError>;

    /// Append to the audit log (called by the EventBus writer task).
    async fn insert_event(&self, session_id: &str, event: &HarnessEvent) -> Result<(), DbError>;

    /// Ordered event history for a session (SSE replay).
    async fn list_events(&self, session_id: &str) -> Result<Vec<StoredEvent>, DbError>;

    /// Record an `ask_human` question. Idempotent on `(session_id, call_id)`.
    async fn insert_human_request(
        &self,
        session_id: &str,
        call_id: &str,
        prompt: &str,
    ) -> Result<HumanInputRequest, DbError>;

    async fn list_human_requests(
        &self,
        session_id: &str,
    ) -> Result<Vec<HumanInputRequest>, DbError>;

    /// Mark an open request answered and queue the answer on the session's
    /// inbox, atomically. `NotFound` / `Conflict` (not open) otherwise.
    async fn answer_human_request(
        &self,
        session_id: &str,
        request_id: i64,
        answer: &str,
    ) -> Result<HumanInputRequest, DbError>;

    /// Queue a user message for the session. Returns the message id.
    async fn enqueue_message(&self, session_id: &str, content: &str) -> Result<i64, DbError>;

    /// Record a revised draft for an existing session and queue `message`
    /// (the agent-facing presentation of it) on its inbox, atomically.
    /// Returns the draft id.
    async fn enqueue_draft(
        &self,
        session_id: &str,
        files: &[DraftFile],
        message: &str,
    ) -> Result<i64, DbError>;

    /// Every draft recorded for the session, oldest first.
    async fn list_drafts(&self, session_id: &str) -> Result<Vec<StoredDraft>, DbError>;

    /// Lease holder only: atomically append all undelivered inbox messages
    /// to `session.context_memory` as user messages (reopening a terminal
    /// session to `AwaitingAgent`), persist, and mark them delivered.
    /// `session` is only modified on success. Returns the number delivered.
    async fn deliver_inbox(&self, session: &mut Session, owner: &str) -> Result<usize, DbError>;

    /// Close connections (end of graceful shutdown).
    async fn close(&self);
}

/// Apply drained inbox messages to a copy of the session (shared by both
/// stores so the semantics can't drift).
pub(crate) fn apply_inbox(session: &Session, messages: &[String]) -> Session {
    let mut next = session.clone();
    for content in messages {
        next.context_memory.push(ChatMessage::user(content.clone()));
    }
    if !messages.is_empty() && next.current_state.is_terminal() {
        next.current_state = HarnessState::AwaitingAgent;
    }
    next
}

// ---------------------------------------------------------------------------
// In-memory test double
// ---------------------------------------------------------------------------

struct MemSession {
    session: Session,
    lease_owner: Option<String>,
    lease_expires: Option<Instant>,
    updated: Instant,
}

impl MemSession {
    fn lease_free_for(&self, owner: &str) -> bool {
        match (&self.lease_owner, self.lease_expires) {
            (None, _) => true,
            (Some(o), _) if o == owner => true,
            (Some(_), Some(exp)) => exp < Instant::now(),
            (Some(_), None) => true,
        }
    }

    fn held_by(&self, owner: &str) -> bool {
        self.lease_owner.as_deref() == Some(owner)
    }
}

struct InboxEntry {
    id: i64,
    session_id: String,
    content: String,
    delivered: bool,
}

#[derive(Default)]
struct MemInner {
    sessions: HashMap<String, MemSession>,
    events: Vec<StoredEvent>,
    requests: Vec<HumanInputRequest>,
    inbox: Vec<InboxEntry>,
    drafts: Vec<StoredDraft>,
    next_id: i64,
}

impl MemInner {
    fn next_id(&mut self) -> i64 {
        self.next_id += 1;
        self.next_id
    }
}

/// In-process [`SessionStore`] for tests and local experiments. Same lease
/// and inbox semantics as [`crate::db::PgStore`], nothing survives the
/// process.
pub struct MemoryStore {
    inner: Mutex<MemInner>,
    lease_ttl: Duration,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new(Duration::from_secs(60))
    }
}

impl MemoryStore {
    pub fn new(lease_ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(MemInner::default()),
            lease_ttl,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Test helper: current lease owner of a session.
    pub fn lease_owner(&self, session_id: &str) -> Option<String> {
        self.lock()
            .sessions
            .get(session_id)
            .and_then(|s| s.lease_owner.clone())
    }
}

#[async_trait]
impl SessionStore for MemoryStore {
    async fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }

    async fn create_session(&self, session: &Session, meta: &SessionMeta) -> Result<bool, DbError> {
        let mut inner = self.lock();
        if inner.sessions.contains_key(&session.session_id) {
            return Ok(false);
        }
        if !meta.draft.is_empty() {
            let id = inner.next_id();
            inner.drafts.push(StoredDraft {
                id,
                session_id: session.session_id.clone(),
                files: meta.draft.clone(),
                created_at: Utc::now(),
            });
        }
        inner.sessions.insert(
            session.session_id.clone(),
            MemSession {
                session: session.clone(),
                lease_owner: None,
                lease_expires: None,
                updated: Instant::now(),
            },
        );
        Ok(true)
    }

    async fn load_session(&self, session_id: &str) -> Result<Session, DbError> {
        self.lock()
            .sessions
            .get(session_id)
            .map(|s| s.session.clone())
            .ok_or_else(|| DbError::NotFound(session_id.to_string()))
    }

    async fn save_state(
        &self,
        session_id: &str,
        owner: &str,
        state: &HarnessState,
        context_memory: &[ChatMessage],
    ) -> Result<(), DbError> {
        let ttl = self.lease_ttl;
        let mut inner = self.lock();
        let s = inner
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| DbError::NotFound(session_id.to_string()))?;
        if !s.held_by(owner) {
            return Err(DbError::LeaseLost(session_id.to_string()));
        }
        s.session.current_state = state.clone();
        s.session.context_memory = context_memory.to_vec();
        s.lease_expires = Some(Instant::now() + ttl);
        s.updated = Instant::now();
        Ok(())
    }

    async fn try_acquire_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError> {
        let ttl = self.lease_ttl;
        let mut inner = self.lock();
        let s = inner
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| DbError::NotFound(session_id.to_string()))?;
        if !s.lease_free_for(owner) {
            return Ok(false);
        }
        s.lease_owner = Some(owner.to_string());
        s.lease_expires = Some(Instant::now() + ttl);
        Ok(true)
    }

    async fn renew_lease(&self, session_id: &str, owner: &str) -> Result<bool, DbError> {
        let ttl = self.lease_ttl;
        let mut inner = self.lock();
        match inner.sessions.get_mut(session_id) {
            Some(s) if s.held_by(owner) => {
                s.lease_expires = Some(Instant::now() + ttl);
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn release_lease(&self, session_id: &str, owner: &str) -> Result<(), DbError> {
        if let Some(s) = self.lock().sessions.get_mut(session_id)
            && s.held_by(owner)
        {
            s.lease_owner = None;
            s.lease_expires = None;
        }
        Ok(())
    }

    async fn release_all_leases(&self, owner: &str) -> Result<u64, DbError> {
        let mut n = 0;
        for s in self.lock().sessions.values_mut() {
            if s.held_by(owner) {
                s.lease_owner = None;
                s.lease_expires = None;
                n += 1;
            }
        }
        Ok(n)
    }

    async fn list_resumable_sessions(&self, limit: i64) -> Result<Vec<String>, DbError> {
        let inner = self.lock();
        let mut ids: Vec<(&String, Instant)> = inner
            .sessions
            .iter()
            .filter(|(id, s)| {
                let free =
                    s.lease_owner.is_none() || s.lease_expires.is_some_and(|e| e < Instant::now());
                let pending_inbox = inner
                    .inbox
                    .iter()
                    .any(|m| &m.session_id == *id && !m.delivered);
                free && (!s.session.current_state.is_terminal() || pending_inbox)
            })
            .map(|(id, s)| (id, s.updated))
            .collect();
        ids.sort_by_key(|(_, updated)| *updated);
        Ok(ids
            .into_iter()
            .take(limit.max(0) as usize)
            .map(|(id, _)| id.clone())
            .collect())
    }

    async fn insert_event(&self, session_id: &str, event: &HarnessEvent) -> Result<(), DbError> {
        let mut inner = self.lock();
        if !inner.sessions.contains_key(session_id) {
            return Err(DbError::NotFound(session_id.to_string()));
        }
        let id = inner.next_id();
        inner.events.push(StoredEvent {
            id,
            session_id: session_id.to_string(),
            ts: Utc::now(),
            event: event.clone(),
        });
        Ok(())
    }

    async fn list_events(&self, session_id: &str) -> Result<Vec<StoredEvent>, DbError> {
        Ok(self
            .lock()
            .events
            .iter()
            .filter(|e| e.session_id == session_id)
            .cloned()
            .collect())
    }

    async fn insert_human_request(
        &self,
        session_id: &str,
        call_id: &str,
        prompt: &str,
    ) -> Result<HumanInputRequest, DbError> {
        let mut inner = self.lock();
        if !inner.sessions.contains_key(session_id) {
            return Err(DbError::NotFound(session_id.to_string()));
        }
        if let Some(existing) = inner
            .requests
            .iter()
            .find(|r| r.session_id == session_id && r.call_id == call_id)
        {
            return Ok(existing.clone());
        }
        let request = HumanInputRequest {
            id: inner.next_id(),
            session_id: session_id.to_string(),
            call_id: call_id.to_string(),
            prompt: prompt.to_string(),
            status: RequestStatus::Open,
            answer: None,
            created_at: Utc::now(),
            answered_at: None,
        };
        inner.requests.push(request.clone());
        Ok(request)
    }

    async fn list_human_requests(
        &self,
        session_id: &str,
    ) -> Result<Vec<HumanInputRequest>, DbError> {
        Ok(self
            .lock()
            .requests
            .iter()
            .filter(|r| r.session_id == session_id)
            .cloned()
            .collect())
    }

    async fn answer_human_request(
        &self,
        session_id: &str,
        request_id: i64,
        answer: &str,
    ) -> Result<HumanInputRequest, DbError> {
        let mut inner = self.lock();
        let inbox_id = inner.next_id();
        let request = inner
            .requests
            .iter_mut()
            .find(|r| r.session_id == session_id && r.id == request_id)
            .ok_or_else(|| DbError::NotFound(format!("request {request_id}")))?;
        if request.status != RequestStatus::Open {
            return Err(DbError::Conflict(format!(
                "request {request_id} is {}",
                request.status.as_str()
            )));
        }
        request.status = RequestStatus::Answered;
        request.answer = Some(answer.to_string());
        request.answered_at = Some(Utc::now());
        let request = request.clone();
        inner.inbox.push(InboxEntry {
            id: inbox_id,
            session_id: session_id.to_string(),
            content: answer_message(request.id, &request.prompt, answer),
            delivered: false,
        });
        Ok(request)
    }

    async fn enqueue_message(&self, session_id: &str, content: &str) -> Result<i64, DbError> {
        let mut inner = self.lock();
        if !inner.sessions.contains_key(session_id) {
            return Err(DbError::NotFound(session_id.to_string()));
        }
        let id = inner.next_id();
        inner.inbox.push(InboxEntry {
            id,
            session_id: session_id.to_string(),
            content: content.to_string(),
            delivered: false,
        });
        Ok(id)
    }

    async fn enqueue_draft(
        &self,
        session_id: &str,
        files: &[DraftFile],
        message: &str,
    ) -> Result<i64, DbError> {
        let mut inner = self.lock();
        if !inner.sessions.contains_key(session_id) {
            return Err(DbError::NotFound(session_id.to_string()));
        }
        let draft_id = inner.next_id();
        inner.drafts.push(StoredDraft {
            id: draft_id,
            session_id: session_id.to_string(),
            files: files.to_vec(),
            created_at: Utc::now(),
        });
        let message_id = inner.next_id();
        inner.inbox.push(InboxEntry {
            id: message_id,
            session_id: session_id.to_string(),
            content: message.to_string(),
            delivered: false,
        });
        Ok(draft_id)
    }

    async fn list_drafts(&self, session_id: &str) -> Result<Vec<StoredDraft>, DbError> {
        Ok(self
            .lock()
            .drafts
            .iter()
            .filter(|d| d.session_id == session_id)
            .cloned()
            .collect())
    }

    async fn deliver_inbox(&self, session: &mut Session, owner: &str) -> Result<usize, DbError> {
        let ttl = self.lease_ttl;
        let mut inner = self.lock();
        let held = inner
            .sessions
            .get(&session.session_id)
            .ok_or_else(|| DbError::NotFound(session.session_id.clone()))?
            .held_by(owner);
        if !held {
            return Err(DbError::LeaseLost(session.session_id.clone()));
        }
        let mut pending: Vec<&mut InboxEntry> = inner
            .inbox
            .iter_mut()
            .filter(|m| m.session_id == session.session_id && !m.delivered)
            .collect();
        if pending.is_empty() {
            return Ok(0);
        }
        pending.sort_by_key(|m| m.id);
        let messages: Vec<String> = pending.iter().map(|m| m.content.clone()).collect();
        for m in pending {
            m.delivered = true;
        }
        let next = apply_inbox(session, &messages);
        let s = inner
            .sessions
            .get_mut(&session.session_id)
            .expect("checked above");
        s.session = next.clone();
        s.lease_expires = Some(Instant::now() + ttl);
        s.updated = Instant::now();
        *session = next;
        Ok(messages.len())
    }

    async fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn leases_guard_writes() {
        let store = MemoryStore::default();
        let session = Session::new("s1");
        assert!(
            store
                .create_session(&session, &SessionMeta::default())
                .await
                .unwrap()
        );
        assert!(
            !store
                .create_session(&session, &SessionMeta::default())
                .await
                .unwrap()
        );

        // Nobody holds it: writes are rejected.
        assert!(matches!(
            store
                .save_state("s1", "a", &HarnessState::AwaitingAgent, &[])
                .await,
            Err(DbError::LeaseLost(_))
        ));
        assert!(store.try_acquire_lease("s1", "a").await.unwrap());
        assert!(
            store.try_acquire_lease("s1", "a").await.unwrap(),
            "re-entrant"
        );
        assert!(!store.try_acquire_lease("s1", "b").await.unwrap());
        store
            .save_state("s1", "a", &HarnessState::AwaitingAgent, &[])
            .await
            .unwrap();
        assert!(matches!(
            store
                .save_state("s1", "b", &HarnessState::Completed, &[])
                .await,
            Err(DbError::LeaseLost(_))
        ));
        store.release_lease("s1", "a").await.unwrap();
        assert!(store.try_acquire_lease("s1", "b").await.unwrap());
        assert_eq!(store.release_all_leases("b").await.unwrap(), 1);
        assert!(matches!(
            store.try_acquire_lease("nope", "a").await,
            Err(DbError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn drafts_are_recorded_and_revisions_queued() {
        let store = MemoryStore::default();
        let draft = vec![DraftFile {
            file_name: "orders.yml".into(),
            yaml: "cubes: []".into(),
        }];
        let meta = SessionMeta {
            draft: draft.clone(),
            ..SessionMeta::default()
        };
        store
            .create_session(&Session::new("s1"), &meta)
            .await
            .unwrap();
        store
            .create_session(&Session::new("s2"), &SessionMeta::default())
            .await
            .unwrap();
        assert_eq!(store.list_drafts("s1").await.unwrap()[0].files, draft);
        assert!(store.list_drafts("s2").await.unwrap().is_empty());

        store
            .enqueue_draft("s1", &draft, "revised draft block")
            .await
            .unwrap();
        assert_eq!(store.list_drafts("s1").await.unwrap().len(), 2);
        assert!(matches!(
            store.enqueue_draft("nope", &draft, "x").await,
            Err(DbError::NotFound(_))
        ));
        store.try_acquire_lease("s1", "a").await.unwrap();
        let mut session = store.load_session("s1").await.unwrap();
        assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 1);
        assert_eq!(
            session.context_memory[0].content.as_deref(),
            Some("revised draft block")
        );
    }

    #[tokio::test]
    async fn expired_leases_can_be_taken_over() {
        let store = MemoryStore::new(Duration::from_millis(10));
        store
            .create_session(&Session::new("s1"), &SessionMeta::default())
            .await
            .unwrap();
        assert!(store.try_acquire_lease("s1", "a").await.unwrap());
        assert!(store.list_resumable_sessions(10).await.unwrap().is_empty());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(store.list_resumable_sessions(10).await.unwrap(), vec!["s1"]);
        assert!(store.try_acquire_lease("s1", "b").await.unwrap());
        assert!(!store.renew_lease("s1", "a").await.unwrap());
    }

    #[tokio::test]
    async fn answers_flow_through_the_inbox_and_reopen_sessions() {
        let store = MemoryStore::default();
        let mut session = Session::new("s1");
        store
            .create_session(&session, &SessionMeta::default())
            .await
            .unwrap();
        store.try_acquire_lease("s1", "a").await.unwrap();
        session.current_state = HarnessState::Completed;
        store
            .save_state("s1", "a", &session.current_state, &session.context_memory)
            .await
            .unwrap();

        let req = store
            .insert_human_request("s1", "call-1", "tax?")
            .await
            .unwrap();
        let again = store
            .insert_human_request("s1", "call-1", "tax?")
            .await
            .unwrap();
        assert_eq!(req.id, again.id, "idempotent per call id");

        // Terminal + nothing queued: not resumable.
        assert!(store.list_resumable_sessions(10).await.unwrap().is_empty());

        let answered = store
            .answer_human_request("s1", req.id, "no")
            .await
            .unwrap();
        assert_eq!(answered.status, RequestStatus::Answered);
        assert!(matches!(
            store.answer_human_request("s1", req.id, "again").await,
            Err(DbError::Conflict(_))
        ));
        assert!(matches!(
            store.answer_human_request("s1", 999, "x").await,
            Err(DbError::NotFound(_))
        ));

        // Lease still held by "a": not resumable by others yet.
        assert!(store.list_resumable_sessions(10).await.unwrap().is_empty());
        store.release_lease("s1", "a").await.unwrap();
        assert_eq!(store.list_resumable_sessions(10).await.unwrap(), vec!["s1"]);

        // Only the lease holder can drain.
        assert!(matches!(
            store.deliver_inbox(&mut session, "a").await,
            Err(DbError::LeaseLost(_))
        ));
        store.try_acquire_lease("s1", "a").await.unwrap();
        assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 1);
        assert_eq!(session.current_state, HarnessState::AwaitingAgent);
        assert!(
            session.context_memory[0]
                .content
                .as_deref()
                .unwrap()
                .contains("no")
        );
        assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 0);
        let persisted = store.load_session("s1").await.unwrap();
        assert_eq!(persisted.current_state, HarnessState::AwaitingAgent);
        assert_eq!(persisted.context_memory.len(), 1);
    }
}
