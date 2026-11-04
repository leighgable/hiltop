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
//! - `GET  /sessions/{id}/result`         — caller-facing result: UUIDs +
//!   YAML file array, FAILURE reason, or `in_progress`
//! - `POST /sessions/{id}/messages`       — inject a user message and (re)run
//! - `GET  /sessions/{id}/events`         — SSE: replay history, then live
//! - `GET  /sessions/{id}/pending`        — pending human approval, if any
//! - `POST /sessions/{id}/decisions`      — approve/deny a pending approval
//!
//! Configuration via env: `HILTOP_BIND` (default `0.0.0.0:8080`),
//! `HILTOP_DB` (default `hiltop.db`), `HILTOP_SANDBOX_DIR`, and the
//! LLM provider variables documented in [`hiltop::llm`],
//! `HILTOP_INGEST_DIR` (enables the `ingest_records` tool, appending JSONL
//! batches under that directory), `HILTOP_SYSTEM_PROMPT` (overrides the
//! embedded default system prompt sent to the model),
//! `HILTOP_APPROVAL_TIMEOUT_SECS` (default 300: how long a harness loop
//! waits for a human decision before continuing on its own),
//! `HILTOP_GRPC_ENDPOINT` (optional: forward every harness event to an
//! external `NotificationService` gRPC endpoint, e.g. a bridge onto
//! RabbitMQ; unset = no forwarding).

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
use hiltop::chat::{ChatMessage, ChatRole};
use hiltop::db::DbPool;
use hiltop::engine::run_harness_loop;
use hiltop::llm::{OpenAiClient, OpenAiConfig};
use hiltop::prompt::DEFAULT_SYSTEM_PROMPT;
use hiltop::resolve::{DataSourceResolver, FileSystemResolver, describe_source};
use hiltop::events::{EventBus, HarnessEvent, LiveEvent};
use hiltop::state::{HarnessState, Session};
use hiltop::tools::ToolRegistry;
use hiltop::tools::ingest::{IngestTool, JsonlSink};
use hiltop::validate::{CubeYamlValidator, FinalAnswerValidator};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// Default wait for a human decision before the harness loop continues.
const DEFAULT_APPROVAL_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct AppState {
    db: DbPool,
    events: EventBus,
    broker: ApprovalBroker,
    agent: Arc<dyn AgentClient>,
    tools: ToolRegistry,
    approval_timeout: Duration,
    answer_validator: Option<Arc<dyn FinalAnswerValidator>>,
    /// Maps Organization/User/Entity URIs to concrete datasource files.
    /// `None` (no HILTOP_DATA_ROOT) leaves resolution to the agent.
    resolver: Option<Arc<dyn DataSourceResolver>>,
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

    let approval_timeout = std::env::var("HILTOP_APPROVAL_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_APPROVAL_TIMEOUT);
    println!("approval timeout: {}s", approval_timeout.as_secs());

    // URI resolution: when HILTOP_DATA_ROOT is set, Organization/User/Entity
    // triples are resolved server-side into concrete, whitelisted data files
    // before the agent ever runs.
    let resolver: Option<Arc<dyn DataSourceResolver>> =
        std::env::var("HILTOP_DATA_ROOT").ok().map(|root| {
            println!("datasource root: {root}");
            Arc::new(FileSystemResolver::new(root)) as Arc<dyn DataSourceResolver>
        });

    let db = DbPool::new(&db_path)?;
    println!("database: {db_path}");

    let mut events = EventBus::new(db.clone());

    // Optional outbound notifications: when HILTOP_GRPC_ENDPOINT is set,
    // every harness event is also forwarded to that NotificationService
    // endpoint (e.g. a gRPC→RabbitMQ bridge). Unset = no forwarding, no
    // connection attempts.
    if let Ok(endpoint) = std::env::var("HILTOP_GRPC_ENDPOINT") {
        events.attach_grpc_sink(&endpoint);
        println!("grpc sink: forwarding events to {endpoint}");
    }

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
    let mut tools = match std::env::var("HILTOP_PYTHON") {
        Ok(python) => ToolRegistry::with_python_at(&sandbox_dir, &python)?,
        Err(_) => ToolRegistry::with_python(&sandbox_dir)?,
    };
    println!("python sandbox working dir: {}", sandbox_dir.display());

    // Data ingestion: enabled when a destination is configured. The
    // destination is deployment config, not agent input — a
    // prompt-injected agent can write batches but cannot redirect them.
    if let Ok(dir) = std::env::var("HILTOP_INGEST_DIR") {
        match JsonlSink::new(&dir) {
            Ok(sink) => {
                tools.add_tool(std::sync::Arc::new(IngestTool::new(sink)));
                println!("ingest: appending JSONL batches to {dir}");
            }
            Err(e) => eprintln!("ingest: HILTOP_INGEST_DIR={dir} unusable: {e}"),
        }
    }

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

    // Enforce the Cube-modeling output contract mechanically: a session
    // whose final answer is not the expected JSON array of parseable YAML
    // files transitions to Failed instead of Completed.
    let answer_validator: Option<Arc<dyn FinalAnswerValidator>> =
        Some(Arc::new(CubeYamlValidator));

    let state = AppState {
        db,
        events,
        broker: ApprovalBroker::new(),
        agent,
        tools,
        approval_timeout,
        answer_validator,
        resolver,
        loops: Arc::new(Mutex::new(HashMap::new())),
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/sessions", post(create_session))
        .route("/sessions/{id}", get(get_session))
        .route("/sessions/{id}/result", get(get_result))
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
    /// Legacy free-form first message.
    message: Option<String>,
    /// Structured Cube-modeling request: the three UUIDs constituting the
    /// datasource URI, plus an optional natural-language description.
    organization: Option<String>,
    user: Option<String>,
    entity: Option<String>,
    description: Option<String>,
}

/// Build the agent-facing user message from a caller request, structured
/// (`organization`/`user`/`entity`/`description`) or free-form (`message`).
fn compose_user_message(body: &CreateSessionBody) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let (Some(org), Some(user), Some(entity)) =
        (&body.organization, &body.user, &body.entity)
    {
        parts.push(format!("organization: {org}\nuser: {user}\nentity: {entity}"));
    }
    if let Some(description) = &body.description {
        parts.push(format!("description: {description}"));
    }
    if let Some(message) = &body.message {
        parts.push(message.clone());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n\n"))
    }
}

async fn create_session(
    State(st): State<AppState>,
    Json(body): Json<CreateSessionBody>,
) -> Result<Json<SessionView>, (StatusCode, Json<Value>)> {
    // Session identity defaults to the Entity UUID: re-requesting the same
    // entity resumes its session (and its accumulated context) instead of
    // starting over.
    let id = body
        .session_id
        .clone()
        .or_else(|| body.entity.clone())
        .unwrap_or_else(|| format!("s-{}", unique_suffix()));

    let session = match st.db.load_session(&id).await {
        Ok(existing) => existing,
        Err(hiltop::db::DbError::NotFound(_)) => {
            let mut message = compose_user_message(&body);

            // Resolve the URI server-side before the agent runs: the agent
            // receives concrete, whitelisted file paths, never hunts for
            // data itself. An unresolvable URI fails fast (400) rather than
            // burning an agent run.
            if let (Some(resolver), (Some(org), Some(user), Some(entity))) =
                (&st.resolver, (&body.organization, &body.user, &body.entity))
            {
                match resolver.resolve(org, user, entity).await {
                    Ok(source) => {
                        let block = describe_source(&source);
                        message = Some(match message {
                            Some(existing) => format!("{existing}\n\n{block}"),
                            None => block,
                        });
                    }
                    Err(e) => {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "error": e.to_string() })),
                        ));
                    }
                }
            }

            let mut session = Session::new(&id);
            session.context_memory.push(system_message());
            if let Some(message) = message {
                session.context_memory.push(ChatMessage::user(message));
            }
            st.db
                .save_state(&id, &session.current_state, &session.context_memory)
                .await
                .map_err(|e| {
                    eprintln!("create_session: save failed: {e}");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "error": "failed to persist session" })),
                    )
                })?;
            session
        }
        Err(e) => {
            eprintln!("create_session: load failed: {e}");
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "failed to load session" })),
            ));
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

/// Structured caller-facing result: the three UUIDs plus the YAML file
/// array on success, a reason on failure, or `in_progress` while the loop
/// is still running.
fn result_json(session: &Session) -> Value {
    let session_id = session.session_id.clone();
    match &session.current_state {
        HarnessState::Completed => {
            let answer = session
                .context_memory
                .iter()
                .rev()
                .find_map(|m| match (&m.role, &m.content) {
                    (ChatRole::Assistant, Some(text)) => Some(text.clone()),
                    _ => None,
                });
            match answer
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .and_then(|files| files.as_array().cloned())
            {
                Some(files) if !files.is_empty() => {
                    let first = &files[0];
                    let files: Vec<Value> = files
                        .iter()
                        .map(|f| {
                            json!({
                                "file_name": f.get("file_name"),
                                "yaml": f.get("yaml"),
                            })
                        })
                        .collect();
                    json!({
                        "status": "completed",
                        "session_id": session_id,
                        "organization": first.get("organization"),
                        "user": first.get("user"),
                        "entity": first.get("entity"),
                        "files": files,
                    })
                }
                _ => json!({
                    "status": "failed",
                    "session_id": session_id,
                    "reason": "final answer was not the expected JSON array",
                }),
            }
        }
        HarnessState::Failed { reason } => json!({
            "status": "failed",
            "session_id": session_id,
            "reason": reason,
        }),
        _ => json!({ "status": "in_progress", "session_id": session_id }),
    }
}

async fn get_result(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let session = st
        .db
        .load_session(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(result_json(&session)))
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
    let approval_timeout = st.approval_timeout;
    let answer_validator = st.answer_validator.clone();
    let loops_arc = st.loops.clone();
    let loop_id = id.clone();

    let handle = tokio::spawn(async move {
        run_harness_loop(
            session,
            db,
            agent,
            tools,
            broker,
            events,
            approval_timeout,
            answer_validator,
        )
        .await;
        loops_arc.lock().unwrap().remove(&loop_id);
    });
    loops.insert(id, handle);
}

/// The system prompt every new session starts with. Deployments can swap
/// the task (or tune the contract) via `HILTOP_SYSTEM_PROMPT` without
/// rebuilding the image.
fn system_message() -> ChatMessage {
    let prompt = std::env::var("HILTOP_SYSTEM_PROMPT")
        .unwrap_or_else(|_| DEFAULT_SYSTEM_PROMPT.to_string());
    ChatMessage::system(prompt)
}

fn unique_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(org: bool, desc: bool) -> CreateSessionBody {
        CreateSessionBody {
            session_id: None,
            message: None,
            organization: org.then(|| "123e4567-e89b-12d3-a456-426614174000".to_string()),
            user: org.then(|| "9f1c2a4e-7b3d-4c5e-9a0b-1d2e3f4a5b6c".to_string()),
            entity: org.then(|| "aaaaaaaa-1111-2222-3333-444444444444".to_string()),
            description: desc.then(|| "monthly sales extract".to_string()),
        }
    }

    #[test]
    fn compose_message_from_structured_request() {
        let message = compose_user_message(&body(true, true)).unwrap();
        assert!(message.contains("organization: 123e4567-e89b-12d3-a456-426614174000"));
        assert!(message.contains("entity: aaaaaaaa-1111-2222-3333-444444444444"));
        assert!(message.contains("description: monthly sales extract"));
    }

    #[test]
    fn compose_message_absent_when_nothing_given() {
        assert!(compose_user_message(&body(false, false)).is_none());
    }

    #[test]
    fn result_view_completed_lifts_uuids_and_files() {
        let answer = serde_json::json!([
            {"organization": "o", "user": "u", "entity": "e",
             "file_name": "a.yml", "yaml": "cubes: []"},
            {"organization": "o", "user": "u", "entity": "e",
             "file_name": "b.yml", "yaml": "views: []"},
        ]);
        let mut session = Session::new("e");
        session.context_memory.push(ChatMessage::assistant(answer.to_string()));
        session.current_state = HarnessState::Completed;

        let result = result_json(&session);
        assert_eq!(result["status"], "completed");
        assert_eq!(result["organization"], "o");
        assert_eq!(result["files"].as_array().unwrap().len(), 2);
        assert_eq!(result["files"][1]["file_name"], "b.yml");
    }

    #[test]
    fn result_view_failed_and_in_progress() {
        let mut session = Session::new("x");
        session.current_state = HarnessState::Failed {
            reason: "yaml is not valid".to_string(),
        };
        assert_eq!(result_json(&session)["status"], "failed");

        session.current_state = HarnessState::AwaitingAgent;
        assert_eq!(result_json(&session)["status"], "in_progress");
    }
}
