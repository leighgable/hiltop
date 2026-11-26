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
//!   every event through [`SessionStore::insert_event`] (PostgreSQL in
//!   production), giving an ordered audit log that late joiners — on any
//!   replica — can replay via `SessionStore::list_events`;
//! - optionally (only when the deployment sets `HILTOP_GRPC_ENDPOINT`), a
//!   background forwarder that hands every event to an external
//!   `NotificationService` gRPC endpoint — e.g. a bridge onto RabbitMQ.
//!   Disabled by default; events published while the endpoint is down are
//!   dropped after logging (the Postgres audit log stays the durable record).
//!
//! This is the "callback" surface for a UI: subscribe, then render
//! [`HarnessEvent`]'s `Display` impl (e.g. `tool call execute_python …`).

use std::fmt;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::state::HarnessState;
use crate::store::SessionStore;

/// Generated from `proto/notifications.proto`. The notification bridge
/// (external to hiltop, e.g. a gRPC→RabbitMQ gateway) implements
/// `NotificationService`; hiltop is only a client.
pub mod notifications {
    tonic::include_proto!("hiltop.notifications");
}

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
    /// The agent raised a question for a human (recorded, non-blocking).
    HumanInputRequested {
        request_id: i64,
        prompt: String,
    },
    /// A human answered a recorded question; the session resumes with it.
    HumanInputAnswered {
        request_id: i64,
        answer: String,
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
            HarnessEvent::HumanInputRequested { request_id, prompt } => {
                write!(f, "human input requested #{request_id}: {prompt}")
            }
            HarnessEvent::HumanInputAnswered { request_id, answer } => {
                write!(f, "human answered #{request_id}: {answer}")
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
    /// Hand-off to the optional gRPC forwarder (`HILTOP_GRPC_ENDPOINT`).
    /// `None` = no forwarding, `publish` skips it entirely.
    grpc: Option<mpsc::UnboundedSender<BusMessage>>,
    grpc_task: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl EventBus {
    /// Create a bus that persists every published event to `store` from a
    /// background task.
    pub fn new(db: Arc<dyn SessionStore>) -> Self {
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
            grpc: None,
            grpc_task: Arc::new(Mutex::new(None)),
        }
    }

    /// Attach a best-effort gRPC sink: every subsequently published event is
    /// also forwarded to the `NotificationService` at `endpoint` (e.g.
    /// `http://rabbitmq-bridge:50051`), one unary `Notify` per event. No-op
    /// if a sink is already attached. Events published while the endpoint is
    /// unreachable queue up until the first successful connect; afterwards a
    /// failing call just logs and drops the event.
    pub fn attach_grpc_sink(&mut self, endpoint: &str) {
        if self.grpc.is_some() {
            return;
        }
        let (tx, rx) = mpsc::unbounded_channel::<BusMessage>();
        let endpoint = endpoint.to_string();
        let task = tokio::spawn(async move { grpc_sink_loop(endpoint, rx).await });
        self.grpc = Some(tx);
        *self.grpc_task.lock().unwrap() = Some(task);
    }

    /// Flush the queue and stop the writer task. Call at shutdown so no
    /// published events are lost.
    pub async fn close(&self) {
        let _ = self.shutdown.send(()).await;
        // Take the handle out first: never hold a std Mutex guard across an
        // await.
        let writer = self.writer.lock().ok().and_then(|mut guard| guard.take());
        if let Some(handle) = writer {
            let _ = handle.await;
        }
        // The gRPC sink is best-effort; abort without waiting for the bridge.
        let grpc = self.grpc_task.lock().ok().and_then(|mut guard| guard.take());
        if let Some(handle) = grpc {
            handle.abort();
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
            event: event.clone(),
        });
        if let Some(tx) = &self.grpc {
            let _ = tx.send(BusMessage {
                session_id: session_id.to_string(),
                event,
            });
        }
    }

    /// Subscribe to the live event stream (all sessions). Returns
    /// immediately with a receiver; missed history is available via
    /// `SessionStore::list_events`.
    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.broadcast.subscribe()
    }
}

/// Drain forwarded events into the external `NotificationService`. Connect
/// first (retrying, so a bridge that starts after hiltop doesn't lose early
/// events — they accumulate in the unbounded queue); then one unary `Notify`
/// per event, serialized. Anything that fails is logged and dropped:
/// notifications must never crash the harness, and the Postgres audit log
/// remains the durable record.
async fn grpc_sink_loop(
    endpoint: String,
    mut rx: mpsc::UnboundedReceiver<BusMessage>,
) {
    use notifications::notification_service_client::NotificationServiceClient;

    let mut client = loop {
        match NotificationServiceClient::connect(endpoint.clone()).await {
            Ok(client) => break client,
            Err(e) => {
                eprintln!("grpc sink: connect to {endpoint} failed: {e}; retrying in 2s");
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    };

    while let Some(msg) = rx.recv().await {
        let event_json = match serde_json::to_string(&msg.event) {
            Ok(json) => json,
            Err(e) => {
                eprintln!("grpc sink: event serialization failed: {e}");
                continue;
            }
        };
        let request = tonic::Request::new(notifications::Notification {
            session_id: msg.session_id,
            event_json,
        });
        match client.notify(request).await {
            Ok(response) => {
                if !response.into_inner().accepted {
                    eprintln!("grpc sink: endpoint rejected an event");
                }
            }
            Err(e) => eprintln!("grpc sink: notify failed: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{HarnessState, Session};
    use crate::store::{MemoryStore, SessionMeta};

    async fn store_with_session(id: &str) -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        store
            .create_session(&Session::new(id), &SessionMeta::default())
            .await
            .unwrap();
        store
    }

    #[tokio::test]
    async fn subscribers_receive_published_events_and_history_is_stored() {
        let db = store_with_session("s1").await;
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

    /// In-process `NotificationService` that records every `Notify` call, so
    /// the gRPC sink can be exercised end-to-end on a real socket.
    #[derive(Default, Clone)]
    struct RecordingBridge {
        received: Arc<Mutex<Vec<(String, String)>>>,
    }

    #[tonic::async_trait]
    impl notifications::notification_service_server::NotificationService
        for RecordingBridge
    {
        async fn notify(
            &self,
            request: tonic::Request<notifications::Notification>,
        ) -> Result<tonic::Response<notifications::NotifyAck>, tonic::Status> {
            let inner = request.into_inner();
            self.received
                .lock()
                .unwrap()
                .push((inner.session_id, inner.event_json));
            Ok(tonic::Response::new(notifications::NotifyAck {
                accepted: true,
            }))
        }
    }

    #[tokio::test]
    async fn grpc_sink_forwards_published_events() {
        use notifications::notification_service_server::NotificationServiceServer;

        let bridge = RecordingBridge::default();
        let received = bridge.received.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(NotificationServiceServer::new(bridge))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                    listener,
                ))
                .await
                .unwrap();
        });

        let db = store_with_session("s1").await;
        let mut bus = EventBus::new(db.clone());
        bus.attach_grpc_sink(&format!("http://{addr}"));

        bus.publish(
            "s1",
            HarnessEvent::ToolCallStarted {
                call_id: "c1".into(),
                name: "execute_python".into(),
                arguments: serde_json::json!({ "code": "1+1" }),
            },
        );

        // The sink retries its initial connect, so poll briefly.
        for _ in 0..100 {
            if !received.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let got = received.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, "s1");
        let event: serde_json::Value = serde_json::from_str(&got[0].1).unwrap();
        assert_eq!(event["kind"], "tool_call_started");
        assert_eq!(event["name"], "execute_python");
    }
}
