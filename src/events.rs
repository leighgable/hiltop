//! Harness notifications: what happened, decoupled from the state machine.
//!
//! The state machine calls [`EventBus::publish`] — a synchronous,
//! non-blocking fire-and-forget — and never waits on a database or a UI.
//! Delivery happens on two channels:
//!
//! - a `tokio::sync::broadcast` for *live* subscribers (a future UI via
//!   SSE/WebSocket, a TUI, log sinks, ...). Fan-out; lagging subscribers are
//!   dropped with a `Lagged` error instead of slowing the loop;
//! - an unbounded queue drained by a background writer task that persists
//!   every event through [`DbPool::insert_event`], giving an ordered audit
//!   log that late joiners can replay via `DbPool::list_events`.
//!
//! This is the "callback" surface for a UI: subscribe, then render
//! [`HarnessEvent`]'s `Display` impl (e.g. `tool call execute_python …`).

use std::fmt;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::approval::HumanDecision;
use crate::db::DbPool;
use crate::state::HarnessState;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HarnessEvent {
    StateChanged {
        from: HarnessState,
        to: HarnessState,
    },
    ToolCallStarted {
        call_id: String,
        name: String,
        arguments: Value,
    },
    ToolCallFinished {
        call_id: String,
        name: String,
        summary: String,
        is_error: bool,
    },
    HumanApprovalRequested {
        prompt: String,
    },
    HumanDecision {
        prompt: String,
        decision: HumanDecision,
    },
}

impl fmt::Display for HarnessEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HarnessEvent::StateChanged { from, to } => write!(f, "state: {from} -> {to}"),
            HarnessEvent::ToolCallStarted {
                call_id,
                name,
                arguments,
            } => write!(
                f,
                "tool call {name} [{call_id}] {}",
                serde_json::to_string(arguments).unwrap_or_default()
            ),
            HarnessEvent::ToolCallFinished {
                name,
                summary,
                is_error,
                ..
            } => {
                let first_line = summary.lines().next().unwrap_or_default();
                let suffix = if *is_error { " (error)" } else { "" };
                write!(f, "tool result {name}: {first_line}{suffix}")
            }
            HarnessEvent::HumanApprovalRequested { prompt } => {
                write!(f, "approval requested: {prompt}")
            }
            HarnessEvent::HumanDecision { prompt, decision } => {
                write!(f, "human decision on \"{prompt}\": {}", decision.summary())
            }
        }
    }
}

/// What actually travels on the broadcast channel: the event plus the
/// session it belongs to, so subscribers (SSE endpoints, printers, ...) can
/// filter per session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveEvent {
    pub session_id: String,
    pub event: HarnessEvent,
}

impl fmt::Display for LiveEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.session_id, self.event)
    }
}

struct BusMessage {
    session_id: String,
    event: HarnessEvent,
}

/// Cloneable handle; pass one into the harness loop, keep one for the UI.
#[derive(Clone)]
pub struct EventBus {
    /// Live fan-out to subscribers.
    broadcast: broadcast::Sender<LiveEvent>,
    /// Hand-off to the background persistence writer.
    queue: mpsc::UnboundedSender<BusMessage>,
    /// Shut the writer down (and drain the queue) on shutdown.
    shutdown: mpsc::Sender<()>,
    writer: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl EventBus {
    /// Create a bus that persists every published event to `db` from a
    /// background task.
    pub fn new(db: DbPool) -> Self {
        let (broadcast, _) = broadcast::channel(256);
        let (queue, mut rx) = mpsc::unbounded_channel::<BusMessage>();
        let (shutdown, mut shutdown_rx) = mpsc::channel(1);

        let writer = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        // Drain whatever is still queued, then exit.
                        while let Ok(msg) = rx.try_recv() {
                            if let Err(e) = db.insert_event(&msg.session_id, &msg.event).await {
                                eprintln!("event persistence failed: {e}");
                            }
                        }
                        break;
                    }
                    msg = rx.recv() => {
                        let Some(msg) = msg else { break };
                        // Best-effort: the audit log must never crash the harness.
                        if let Err(e) = db.insert_event(&msg.session_id, &msg.event).await {
                            eprintln!("event persistence failed: {e}");
                        }
                    }
                }
            }
        });

        Self {
            broadcast,
            queue,
            shutdown,
            writer: Arc::new(Mutex::new(Some(writer))),
        }
    }

    /// Flush the queue and stop the writer task. Call at shutdown so no
    /// published events are lost.
    pub async fn close(&self) {
        let _ = self.shutdown.send(()).await;
        if let Ok(mut guard) = self.writer.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.await;
            }
        }
    }

    /// Emit an event. Synchronous and non-blocking: the state machine can
    /// publish mid-step without awaiting anything.
    pub fn publish(&self, session_id: &str, event: HarnessEvent) {
        // Live fan-out first so UI updates are never delayed by the database.
        let _ = self.broadcast.send(LiveEvent {
            session_id: session_id.to_string(),
            event: event.clone(),
        }); // no subscribers is fine
        // Both sends only fail when the receivers are gone; notifications are
        // best-effort by design.
        let _ = self.queue.send(BusMessage {
            session_id: session_id.to_string(),
            event,
        });
    }

    /// Subscribe to the live event stream (all sessions). Returns
    /// immediately with a receiver; missed history is available via
    /// `DbPool::list_events`.
    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.broadcast.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::HarnessState;

    #[tokio::test]
    async fn subscribers_receive_published_events_and_history_is_stored() {
        let db = DbPool::in_memory().unwrap();
        let bus = EventBus::new(db.clone());
        let mut rx = bus.subscribe();

        bus.publish(
            "s1",
            HarnessEvent::ToolCallStarted {
                call_id: "c1".into(),
                name: "execute_python".into(),
                arguments: serde_json::json!({ "code": "1+1" }),
            },
        );

        let received = rx.recv().await.unwrap();
        assert!(matches!(received.event, HarnessEvent::ToolCallStarted { .. }));
        assert!(received.event.to_string().contains("tool call execute_python"));
        assert_eq!(received.session_id, "s1");

        // Give the writer task a moment to drain the queue.
        for _ in 0..50 {
            if !db.list_events("s1").await.unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let history = db.list_events("s1").await.unwrap();
        assert_eq!(history.len(), 1);
        assert!(matches!(
            history[0].event,
            HarnessEvent::ToolCallStarted { .. }
        ));
    }

    #[tokio::test]
    async fn display_rendering() {
        let ev = HarnessEvent::StateChanged {
            from: HarnessState::Initialized,
            to: HarnessState::AwaitingAgent,
        };
        assert_eq!(ev.to_string(), "state: initialized -> awaiting_agent");
    }
}
