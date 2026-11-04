//! `hiltop-service`: an axum-based HTTP microservice hosting the agent
//! harness. Each session runs its own harness loop as a background tokio
//! task; axum::serve handles many concurrent connections on a multi-threaded
//! runtime.
//!
//! API overview:
//!
//! - `GET  /health`                       — liveness probe
//! - `POST /sessions`                     — create (or resume) a session and
//!   start its harness loop
//! - `GET  /sessions/{id}`                — session state + context memory
//! - `POST /sessions/{id}/messages`       — inject a user message and (re)run
//! - `GET  /sessions/{id}/events`         — SSE: replay history, then live
//! - `GET  /sessions/{id}/pending`        — pending human approval, if any
//! - `POST /sessions/{id}/decisions`      — approve/deny a pending approval
//!
//! Configuration via env: `HILTOP_BIND` (default `0.0.0.0:8080`),
//! `HILTOP_DB` (default `hiltop.db`), `HILTOP_SANDBOX_DIR`, and the
//! LLM provider variables documented in [`hiltop::llm`].

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use hiltop::agent::{AgentClient, UnconfiguredAgent};
use hiltop::approval::{ApprovalBroker, HumanDecision};
use hiltop::chat::ChatMessage;
use hiltop::db::DbPool;
use hiltop::engine::run_harness_loop;
use hiltop::llm::{OpenAiClient, OpenAiConfig};
use hiltop::events::{EventBus, HarnessEvent, LiveEvent};
use hiltop::state::{HarnessState, Session};
use hiltop::tools::ToolRegistry;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// How long a harness loop waits for a human decision before continuing.
const APPROVAL_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct AppState {
    db: DbPool,
    events: EventBus,
    broker: ApprovalBroker,
    agent: Arc<dyn AgentClient>,
    tools: ToolRegistry,
    /// Session loops currently running, keyed by session id.
    loops: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bind = std::env::var("HILTOP_BIND").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let db_path = std::env::var("HILTOP_DB").unwrap_or_else(|_| "hiltop.db".to_string());
    let sandbox_dir = std::env::var("HILTOP_SANDBOX_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("hiltop-sandbox"));

    let db = DbPool::new(&db_path)?;
    println!("database: {db_path}");

    let events = EventBus::new(db.clone());

    // Log sink: prints every session's events. Replace/add subscribers as
    // needed (SSE endpoint below covers live UI needs).
    {
        let mut rx = events.subscribe();
        tokio::spawn(async move {
            while let Ok(envelope) = rx.recv().await {
                println!("[{envelope}]");
            }
        });
    }

    // HILTOP_PYTHON pins the interpreter (e.g. a nix venv with
    // matplotlib/pandas for figure + DataFrame capture); otherwise python3
    // is resolved from PATH.
    let tools = match std::env::var("HILTOP_PYTHON") {
        Ok(python) => ToolRegistry::with_python_at(&sandbox_dir, &python)?,
        Err(_) => ToolRegistry::with_python(&sandbox_dir)?,
    };
    println!("python sandbox working dir: {}", sandbox_dir.display());

    // LLM client: configured from HILTOP_LLM_* env vars at container
    // *runtime* — the endpoint/key/model are never baked into the image.
    // Unset base URL falls back to `UnconfiguredAgent` (sessions fail
    // loudly rather than silently hitting a default provider).
    let agent: Arc<dyn AgentClient> = match OpenAiConfig::from_env()? {
        Some(config) => {
            let schemas = tools
                .tool_infos()
                .into_iter()
                .map(tools::ToolSchema::from)
                .collect();
            println!(
                "llm: {} model={}",
                config.base_url, config.model
            );
            Arc::new(OpenAiClient::new(config, schemas)?)
        }
        None => {
            println!("llm: HILTOP_LLM_BASE_URL unset; sessions will fail until configured");
            Arc::new(UnconfiguredAgent)
        }
    };

    let state = AppState {
        db,
        events,
        broker: ApprovalBroker::new(),
        agent,
        tools,
        loops: Arc::new(Mutex::new(HashMap::new())),
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/sessions", post(create_session))
        .route("/sessions/{id}", get(get_session))
        .route("/sessions/{id}/messages", post(post_message))
        .route("/sessions/{id}/events", get(sse_events))
        .route("/sessions/{id}/pending", get(get_pending))
        .route("/sessions/{id}/decisions", post(post_decision))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind).await?;
    println!("listening on http://{bind}");
    axum::serve(listener, app).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

/// Serializable view of a session for API responses.
#[derive(Serialize)]
struct SessionView {
    session_id: String,
    current_state: HarnessState,
    context_memory: Vec<ChatMessage>,
}

impl From<&Session> for SessionView {
    fn from(s: &Session) -> Self {
        Self {
            session_id: s.session_id.clone(),
            current_state: s.current_state.clone(),
            context_memory: s.context_memory.clone(),
        }
    }
}

#[derive(Deserialize)]
struct CreateSessionBody {
    session_id: Option<String>,
    /// Optional first user message.
    message: Option<String>,
}

async fn create_session(
    State(st): State<AppState>,
    Json(body): Json<CreateSessionBody>,
) -> Result<Json<SessionView>, StatusCode> {
    let id = body
        .session_id
        .unwrap_or_else(|| format!("s-{}", unique_suffix()));

    let session = match st.db.load_session(&id).await {
        Ok(existing) => existing,
        Err(hiltop::db::DbError::NotFound(_)) => {
            let mut session = Session::new(&id);
            if let Some(message) = body.message {
                session.context_memory.push(ChatMessage::user(message));
            }
            st.db
                .save_state(&id, &session.current_state, &session.context_memory)
                .await
                .map_err(|e| {
                    eprintln!("create_session: save failed: {e}");
                    StatusCode::INTERNAL_SERVER_ERROR
                })?;
            session
        }
        Err(e) => {
            eprintln!("create_session: load failed: {e}");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };

    spawn_loop(&st, session.clone());
    Ok(Json(SessionView::from(&session)))
}

async fn get_session(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<SessionView>, StatusCode> {
    let session = st
        .db
        .load_session(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(SessionView::from(&session)))
}

#[derive(Deserialize)]
struct MessageBody {
    content: String,
}

async fn post_message(
    State(st): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<MessageBody>,
) -> Result<Json<SessionView>, StatusCode> {
    let mut session = st
        .db
        .load_session(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;

    session.context_memory.push(ChatMessage::user(body.content));

    // Terminal state? Restart the loop so the agent reacts to the message.
    if matches!(
        session.current_state,
        HarnessState::Completed | HarnessState::Failed { .. }
    ) {
        session.current_state = HarnessState::AwaitingAgent;
    }

    st.db
        .save_state(&id, &session.current_state, &session.context_memory)
        .await
        .map_err(|e| {
            eprintln!("post_message: save failed: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    spawn_loop(&st, session.clone());
    Ok(Json(SessionView::from(&session)))
}

/// SSE stream for one session: replay the persisted event history, then
/// follow the live broadcast. Survives slow consumers via keep-alive; missed
/// events while disconnected can be re-fetched from `GET /sessions/{id}` or
/// by reconnecting (history is replayed on every connect).
async fn sse_events(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> Sse<impl futures_core::Stream<Item = Result<SseEvent, Infallible>>> {
    let mut rx = st.events.subscribe();
    let db = st.db.clone();
    let session_id = id.clone();

    let stream = async_stream::stream! {
        if let Ok(history) = db.list_events(&session_id).await {
            for stored in history {
                if let Ok(event) = to_sse(stored.event) {
                    yield Ok(event);
                }
            }
        }
        loop {
            match rx.recv().await {
                Ok(LiveEvent { session_id: sid, event }) if sid == session_id => {
                    if let Ok(event) = to_sse(event) {
                        yield Ok(event);
                    }
                }
                // Another session's event: skip.
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // Consumer fell behind; history replay covers the gap on
                    // the next reconnect, so just keep streaming.
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

fn to_sse(event: HarnessEvent) -> Result<SseEvent, axum::Error> {
    let kind = serde_json::to_value(&event)
        .ok()
        .and_then(|v| v.get("kind").and_then(Value::as_str).map(String::from))
        .unwrap_or_else(|| "event".to_string());
    SseEvent::default().event(&kind).json_data(event)
}

async fn get_pending(State(st): State<AppState>, Path(id): Path<String>) -> Response {
    match st.broker.pending_prompt(&id) {
        Some(prompt) => (
            StatusCode::OK,
            Json(json!({ "pending": true, "prompt": prompt })),
        )
            .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "pending": false })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct DecisionBody {
    approved: bool,
    comment: Option<String>,
}

async fn post_decision(
    State(st): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<DecisionBody>,
) -> Response {
    let decision = if body.approved {
        HumanDecision::Approved { comment: body.comment }
    } else {
        HumanDecision::Denied { comment: body.comment }
    };
    match st.broker.resolve(&id, decision) {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "recorded" }))).into_response(),
        Err(_) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "no pending approval for this session" })),
        )
            .into_response(),
    }
}

// ---------------------------------------------------------------------------
// Harness loop spawning
// ---------------------------------------------------------------------------

/// Spawn a harness loop for `session` unless one is already running for it.
fn spawn_loop(st: &AppState, session: Session) {
    let mut loops = st.loops.lock().unwrap();
    if loops.contains_key(&session.session_id) {
        return;
    }

    let id = session.session_id.clone();
    let db = st.db.clone();
    let agent = st.agent.clone();
    let tools = st.tools.clone();
    let broker = st.broker.clone();
    let events = st.events.clone();
    let loops_arc = st.loops.clone();
    let loop_id = id.clone();

    let handle = tokio::spawn(async move {
        run_harness_loop(session, db, agent, tools, broker, events, APPROVAL_TIMEOUT).await;
        loops_arc.lock().unwrap().remove(&loop_id);
    });
    loops.insert(id, handle);
}

fn unique_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}
