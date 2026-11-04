//! Human-in-the-loop approval broker.
//!
//! While a session is in `AwaitingHumanApproval`, it registers the pending
//! prompt on the [`ApprovalBroker`] keyed by session id and waits up to a
//! timeout ([`wait_for_decision`]). A human (or an external system) answers
//! via the HTTP API (see `server.rs`):
//!
//! - `GET  /sessions/{id}/pending`   — the current pending prompt (404 if none)
//! - `POST /sessions/{id}/decisions` — `{"approved": true, "comment": "..."}`
//!
//! If nobody answers before the timeout, the wait resolves with
//! [`HumanDecision::Timeout`] and the harness loop continues on its own.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum HumanDecision {
    Approved { comment: Option<String> },
    Denied { comment: Option<String> },
    /// Nobody answered before the timeout; the harness proceeds anyway.
    Timeout,
}

impl HumanDecision {
    /// Short sentence injected into the agent's context.
    pub fn summary(&self) -> String {
        match self {
            HumanDecision::Approved { comment } => match comment {
                Some(c) => format!("approved ({c})"),
                None => "approved".to_string(),
            },
            HumanDecision::Denied { comment } => match comment {
                Some(c) => format!("denied ({c})"),
                None => "denied".to_string(),
            },
            HumanDecision::Timeout => {
                "no response before the timeout; proceeding automatically".to_string()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalError {
    /// Another approval request is already pending (single-flight).
    AlreadyPending,
    /// A decision was submitted but nothing is pending.
    NonePending,
}

impl fmt::Display for ApprovalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ApprovalError::AlreadyPending => write!(f, "an approval is already pending"),
            ApprovalError::NonePending => write!(f, "no approval is pending"),
        }
    }
}

impl Error for ApprovalError {}

/// Multi-session, single-flight-per-session broker shared between the
/// harness loops and the HTTP server.
#[derive(Debug, Clone)]
pub struct ApprovalBroker {
    inner: Arc<Mutex<BrokerInner>>,
}

#[derive(Debug, Default)]
struct BrokerInner {
    pending: HashMap<String, PendingApproval>,
}

#[derive(Debug)]
struct PendingApproval {
    prompt: String,
    tx: oneshot::Sender<HumanDecision>,
}

impl Default for ApprovalBroker {
    fn default() -> Self {
        Self::new()
    }
}

impl ApprovalBroker {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(BrokerInner::default())),
        }
    }

    /// The currently pending prompt for `session_id`, if any.
    pub fn pending_prompt(&self, session_id: &str) -> Option<String> {
        self.inner
            .lock()
            .ok()?
            .pending
            .get(session_id)
            .map(|p| p.prompt.clone())
    }

    /// Register a new pending approval for `session_id`. Fails if that
    /// session already has one.
    pub fn request_decision(
        &self,
        session_id: &str,
        prompt: String,
    ) -> Result<oneshot::Receiver<HumanDecision>, ApprovalError> {
        let mut inner = self.inner.lock().map_err(|_| ApprovalError::AlreadyPending)?;
        if inner.pending.contains_key(session_id) {
            return Err(ApprovalError::AlreadyPending);
        }
        let (tx, rx) = oneshot::channel();
        inner
            .pending
            .insert(session_id.to_string(), PendingApproval { prompt, tx });
        Ok(rx)
    }

    /// Resolve (and clear) the pending approval for `session_id`.
    pub fn resolve(&self, session_id: &str, decision: HumanDecision) -> Result<(), ApprovalError> {
        let pending = self
            .inner
            .lock()
            .map_err(|_| ApprovalError::AlreadyPending)?
            .pending
            .remove(session_id)
            .ok_or(ApprovalError::NonePending)?;
        // If the receiver is gone (e.g. timed out just now), that's fine.
        let _ = pending.tx.send(decision);
        Ok(())
    }

    fn clear(&self, session_id: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.pending.remove(session_id);
        }
    }
}

/// Register `prompt` on the broker for `session_id` and wait up to `timeout`
/// for a human decision. Always resolves: [`HumanDecision::Timeout`] on
/// expiry.
pub async fn wait_for_decision(
    broker: &ApprovalBroker,
    session_id: &str,
    prompt: &str,
    timeout: Duration,
) -> HumanDecision {
    let rx = match broker.request_decision(session_id, prompt.to_string()) {
        Ok(rx) => rx,
        // Session already has a pending approval; treat as "can't ask now".
        Err(_) => return HumanDecision::Timeout,
    };

    let decision = match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(decision)) => decision,
        // Sender dropped or timeout elapsed.
        _ => HumanDecision::Timeout,
    };

    // Free the slot for the next approval (unless someone already resolved it).
    broker.clear(session_id);
    decision
}


#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn decision_times_out_and_clears_pending() {
        let broker = ApprovalBroker::new();
        let decision =
            wait_for_decision(&broker, "s1", "ok?", Duration::from_millis(100)).await;
        assert_eq!(decision, HumanDecision::Timeout);
        assert_eq!(broker.pending_prompt("s1"), None);
    }

    #[tokio::test]
    async fn concurrent_sessions_have_independent_approvals() {
        let broker = ApprovalBroker::new();
        let rx1 = broker
            .request_decision("s1", "deploy to prod?".to_string())
            .unwrap();
        let rx2 = broker
            .request_decision("s2", "delete the database?".to_string())
            .unwrap();

        assert_eq!(
            broker.pending_prompt("s1").as_deref(),
            Some("deploy to prod?")
        );
        assert_eq!(
            broker.pending_prompt("s2").as_deref(),
            Some("delete the database?")
        );

        broker
            .resolve("s1", HumanDecision::Approved { comment: None })
            .unwrap();
        assert_eq!(rx1.await.unwrap(), HumanDecision::Approved { comment: None });

        // s2 untouched; s1 already resolved.
        assert!(broker.resolve("s1", HumanDecision::Denied { comment: None }).is_err());
        broker
            .resolve("s2", HumanDecision::Denied { comment: Some("no".into()) })
            .unwrap();
        assert_eq!(
            rx2.await.unwrap(),
            HumanDecision::Denied { comment: Some("no".into()) }
        );
    }
}
