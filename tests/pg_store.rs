//! PostgreSQL integration tests for [`PgStore`] and the engine/runner on top
//! of it. Run in the nix dev shell:
//!
//! ```sh
//! hiltop-pg-start
//! cargo test --features pg-tests
//! ```
//!
//! `#[sqlx::test]` creates a throwaway database per test from `DATABASE_URL`
//! and applies `./migrations`.
#![cfg(feature = "pg-tests")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use hiltop::agent::{AgentClient, AgentError, AgentTurn};
use hiltop::chat::{ChatMessage, ChatRole};
use hiltop::db::PgStore;
use hiltop::engine::{LoopContext, LoopExit, run_harness_loop};
use hiltop::events::{EventBus, HarnessEvent};
use hiltop::human::RequestStatus;
use hiltop::runner::{KickOutcome, SessionRunner};
use hiltop::state::{HarnessState, Session};
use hiltop::store::{DbError, SessionMeta, SessionStore};
use hiltop::tools::ToolRegistry;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

fn store(pool: PgPool) -> Arc<PgStore> {
    Arc::new(PgStore::from_pool(pool, Duration::from_secs(60)))
}

async fn create(store: &PgStore, id: &str) {
    let meta = SessionMeta {
        organization: Some("org".into()),
        user: Some("user".into()),
        entity: Some(id.into()),
        draft: Vec::new(),
    };
    assert!(
        store
            .create_session(&Session::new(id), &meta)
            .await
            .unwrap()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn sessions_round_trip_under_lease(pool: PgPool) {
    let store = store(pool);
    create(&store, "s1").await;
    assert!(
        !store
            .create_session(&Session::new("s1"), &SessionMeta::default())
            .await
            .unwrap()
    );

    let mut ctx = vec![ChatMessage::system("sys"), ChatMessage::user("hi")];
    assert!(matches!(
        store
            .save_state("s1", "a", &HarnessState::AwaitingAgent, &ctx)
            .await,
        Err(DbError::LeaseLost(_))
    ));
    assert!(store.try_acquire_lease("s1", "a").await.unwrap());
    assert!(!store.try_acquire_lease("s1", "b").await.unwrap());
    ctx.push(ChatMessage::assistant("ok"));
    let failed = HarnessState::Failed {
        reason: "nope".into(),
    };
    store.save_state("s1", "a", &failed, &ctx).await.unwrap();

    let loaded = store.load_session("s1").await.unwrap();
    assert_eq!(loaded.current_state, failed);
    assert_eq!(loaded.context_memory, ctx);

    let kind: String =
        sqlx::query_scalar("SELECT state_kind FROM sessions WHERE session_id = 's1'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(kind, "failed");

    assert!(store.renew_lease("s1", "a").await.unwrap());
    assert!(!store.renew_lease("s1", "b").await.unwrap());
    store.release_lease("s1", "a").await.unwrap();
    assert!(store.try_acquire_lease("s1", "b").await.unwrap());
    assert_eq!(store.release_all_leases("b").await.unwrap(), 1);

    assert!(matches!(
        store.load_session("nope").await,
        Err(DbError::NotFound(_))
    ));
    assert!(matches!(
        store.try_acquire_lease("nope", "a").await,
        Err(DbError::NotFound(_))
    ));
    assert!(matches!(
        store
            .save_state("nope", "a", &HarnessState::Completed, &[])
            .await,
        Err(DbError::NotFound(_))
    ));
    store.ping().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn expired_leases_are_resumable(pool: PgPool) {
    let store = Arc::new(PgStore::from_pool(pool, Duration::from_millis(200)));
    create(&store, "s1").await;
    create(&store, "done").await;
    assert!(store.try_acquire_lease("done", "a").await.unwrap());
    store
        .save_state("done", "a", &HarnessState::Completed, &[])
        .await
        .unwrap();
    store.release_lease("done", "a").await.unwrap();

    // Fresh non-terminal session: resumable. Terminal one: not.
    assert_eq!(store.list_resumable_sessions(10).await.unwrap(), vec!["s1"]);
    assert!(store.try_acquire_lease("s1", "a").await.unwrap());
    assert!(store.list_resumable_sessions(10).await.unwrap().is_empty());

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(store.list_resumable_sessions(10).await.unwrap(), vec!["s1"]);
    assert!(
        store.try_acquire_lease("s1", "b").await.unwrap(),
        "take over"
    );
    assert!(!store.renew_lease("s1", "a").await.unwrap());

    // Terminal session with a queued message becomes resumable.
    store.enqueue_message("done", "more").await.unwrap();
    assert_eq!(
        store.list_resumable_sessions(10).await.unwrap(),
        vec!["done"]
    );
    assert!(matches!(
        store.enqueue_message("nope", "x").await,
        Err(DbError::NotFound(_))
    ));
}

#[sqlx::test(migrations = "./migrations")]
async fn events_are_logged_in_order(pool: PgPool) {
    let store = store(pool);
    create(&store, "s1").await;
    for i in 0..3 {
        store
            .insert_event(
                "s1",
                &HarnessEvent::HumanInputRequested {
                    request_id: i,
                    prompt: format!("q{i}"),
                },
            )
            .await
            .unwrap();
    }
    let events = store.list_events("s1").await.unwrap();
    assert_eq!(events.len(), 3);
    assert!(events.windows(2).all(|w| w[0].id < w[1].id));
    assert!(matches!(
        events[2].event,
        HarnessEvent::HumanInputRequested { request_id: 2, .. }
    ));
    // FK: events need a session.
    assert!(
        store
            .insert_event(
                "nope",
                &HarnessEvent::HumanInputAnswered {
                    request_id: 1,
                    answer: "a".into()
                }
            )
            .await
            .is_err()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn human_answers_flow_through_the_inbox(pool: PgPool) {
    let store = store(pool);
    create(&store, "s1").await;
    let req = store
        .insert_human_request("s1", "call-1", "tax?")
        .await
        .unwrap();
    let again = store
        .insert_human_request("s1", "call-1", "tax?")
        .await
        .unwrap();
    assert_eq!(req.id, again.id, "idempotent per call id");
    assert_eq!(req.status, RequestStatus::Open);

    let answered = store
        .answer_human_request("s1", req.id, "no")
        .await
        .unwrap();
    assert_eq!(answered.status, RequestStatus::Answered);
    assert_eq!(answered.answer.as_deref(), Some("no"));
    assert!(answered.answered_at.is_some());
    assert!(matches!(
        store.answer_human_request("s1", req.id, "again").await,
        Err(DbError::Conflict(_))
    ));
    assert!(matches!(
        store.answer_human_request("other", req.id, "x").await,
        Err(DbError::NotFound(_))
    ));
    assert_eq!(store.list_human_requests("s1").await.unwrap().len(), 1);

    // Mark the session finished, then drain: it reopens with the answer.
    assert!(store.try_acquire_lease("s1", "a").await.unwrap());
    let mut session = store.load_session("s1").await.unwrap();
    session.current_state = HarnessState::Completed;
    store
        .save_state("s1", "a", &session.current_state, &session.context_memory)
        .await
        .unwrap();
    store.enqueue_message("s1", "second").await.unwrap();

    assert!(matches!(
        store.deliver_inbox(&mut session, "b").await,
        Err(DbError::LeaseLost(_))
    ));
    assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 2);
    assert_eq!(session.current_state, HarnessState::AwaitingAgent);
    assert!(
        session.context_memory[0]
            .content
            .as_deref()
            .unwrap()
            .contains("no")
    );
    assert_eq!(session.context_memory[1].content.as_deref(), Some("second"));
    assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 0);

    let persisted = store.load_session("s1").await.unwrap();
    assert_eq!(persisted.current_state, HarnessState::AwaitingAgent);
    assert_eq!(persisted.context_memory.len(), 2);
}

/// Asks once, then finishes; counts calls.
struct ScriptedAgent {
    calls: AtomicUsize,
    gate: tokio::sync::Semaphore,
}

impl ScriptedAgent {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            gate: tokio::sync::Semaphore::new(if open { 1_000 } else { 0 }),
        })
    }
}

#[async_trait]
impl AgentClient for ScriptedAgent {
    async fn complete(&self, ctx: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.gate.acquire().await.unwrap().forget();
        if !ctx.iter().any(|m| m.tool_calls.is_some()) {
            return Ok(AgentTurn::RequestHuman {
                call_id: "ask-1".into(),
                prompt: "1. include tax? (default: no)".into(),
            });
        }
        Ok(AgentTurn::FinalAnswer {
            text: format!("answer after {} messages", ctx.len()),
        })
    }
}

fn loop_ctx(store: Arc<PgStore>, agent: Arc<dyn AgentClient>, owner: &str) -> LoopContext {
    LoopContext {
        store: store.clone(),
        agent,
        tools: ToolRegistry::new(),
        events: EventBus::new(store),
        answer_validator: None,
        owner: owner.into(),
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn harness_loop_records_questions_and_resumes_on_answers(pool: PgPool) {
    let store = store(pool);
    create(&store, "s1").await;
    let ctx = loop_ctx(store.clone(), ScriptedAgent::new(true), "pod-a");

    assert!(store.try_acquire_lease("s1", "pod-a").await.unwrap());
    let session = store.load_session("s1").await.unwrap();
    let exit = run_harness_loop(session, &ctx, &CancellationToken::new()).await;
    assert_eq!(exit, LoopExit::Finished);

    let done = store.load_session("s1").await.unwrap();
    assert_eq!(done.current_state, HarnessState::Completed);
    let requests = store.list_human_requests("s1").await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].status, RequestStatus::Open);
    let len = done.context_memory.len();

    store
        .answer_human_request("s1", requests[0].id, "tax included")
        .await
        .unwrap();
    let session = store.load_session("s1").await.unwrap();
    let exit = run_harness_loop(session, &ctx, &CancellationToken::new()).await;
    assert_eq!(exit, LoopExit::Finished);
    let resumed = store.load_session("s1").await.unwrap();
    let new = &resumed.context_memory[len..];
    assert_eq!(
        new.len(),
        2,
        "only the answer and the revised result: {new:?}"
    );
    assert_eq!(new[0].role, ChatRole::User);
    assert!(new[0].content.as_deref().unwrap().contains("tax included"));

    // The event writer persisted the history (async; poll briefly).
    let mut found = false;
    for _ in 0..100 {
        let events = store.list_events("s1").await.unwrap();
        if events
            .iter()
            .any(|e| matches!(e.event, HarnessEvent::HumanInputRequested { .. }))
        {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(found);
    ctx.events.close().await;
}

async fn wait_until<F: Fn() -> bool>(f: F) {
    for _ in 0..300 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

#[sqlx::test(migrations = "./migrations")]
async fn replicas_share_sessions_and_hand_over_on_shutdown(pool: PgPool) {
    let store = store(pool);
    create(&store, "s1").await;
    let agent = ScriptedAgent::new(false);

    let shutdown_a = CancellationToken::new();
    let a = SessionRunner::new(
        loop_ctx(store.clone(), agent.clone(), "pod-a"),
        shutdown_a.clone(),
        Duration::from_secs(60),
    );
    let b = SessionRunner::new(
        loop_ctx(store.clone(), agent.clone(), "pod-b"),
        CancellationToken::new(),
        Duration::from_secs(60),
    );

    assert_eq!(a.kick("s1").await.unwrap(), KickOutcome::Started);
    wait_until(|| agent.calls.load(Ordering::SeqCst) == 1).await;
    assert_eq!(b.kick("s1").await.unwrap(), KickOutcome::RunningElsewhere);
    assert_eq!(b.sweep(10).await.unwrap(), 0);

    // SIGTERM on pod-a: loop stops mid-agent-call, lease released.
    shutdown_a.cancel();
    a.shutdown(Duration::from_secs(2)).await;
    let owner: Option<String> =
        sqlx::query_scalar("SELECT lease_owner FROM sessions WHERE session_id = 's1'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(owner, None);
    assert_eq!(
        store.load_session("s1").await.unwrap().current_state,
        HarnessState::AwaitingAgent
    );

    // pod-b's sweeper resumes it and finishes the work.
    agent.gate.add_permits(1_000);
    assert_eq!(b.sweep(10).await.unwrap(), 1);
    wait_until(|| b.running_count() == 0).await;
    assert_eq!(
        store.load_session("s1").await.unwrap().current_state,
        HarnessState::Completed
    );
    assert_eq!(store.list_human_requests("s1").await.unwrap().len(), 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn drafts_are_recorded_with_the_session_and_queued_as_revisions(pool: PgPool) {
    use hiltop::draft::DraftFile;

    let store = store(pool);
    let draft = vec![
        DraftFile {
            file_name: "orders.yml".into(),
            yaml: "# description: Orders cube.\ncubes: []\n".into(),
        },
        DraftFile {
            file_name: "broken.yml".into(),
            yaml: "cubes: [unclosed\n".into(),
        },
    ];
    let meta = SessionMeta {
        draft: draft.clone(),
        ..SessionMeta::default()
    };
    assert!(
        store
            .create_session(&Session::new("s1"), &meta)
            .await
            .unwrap()
    );
    // A losing concurrent create must not record a second draft.
    assert!(
        !store
            .create_session(&Session::new("s1"), &meta)
            .await
            .unwrap()
    );
    let drafts = store.list_drafts("s1").await.unwrap();
    assert_eq!(drafts.len(), 1);
    assert_eq!(drafts[0].files, draft);

    create(&store, "s2").await;
    assert!(store.list_drafts("s2").await.unwrap().is_empty());

    // Revision: draft row + inbox message, atomically.
    let id = store
        .enqueue_draft("s1", &draft[..1], "REVISED DRAFT block")
        .await
        .unwrap();
    let drafts = store.list_drafts("s1").await.unwrap();
    assert_eq!(drafts.len(), 2);
    assert_eq!(drafts[1].id, id);
    assert_eq!(drafts[1].files.len(), 1);
    assert!(matches!(
        store.enqueue_draft("nope", &draft, "x").await,
        Err(DbError::NotFound(_))
    ));

    assert!(store.try_acquire_lease("s1", "a").await.unwrap());
    let mut session = store.load_session("s1").await.unwrap();
    assert_eq!(store.deliver_inbox(&mut session, "a").await.unwrap(), 1);
    assert_eq!(
        session.context_memory.last().unwrap().content.as_deref(),
        Some("REVISED DRAFT block")
    );
}
