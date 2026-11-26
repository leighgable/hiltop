//! The harness state machine.
//!
//! Design: one [`step`] performs exactly one unit of work and returns the
//! *next* state (or `None` for terminal states). [`run_harness_loop`] is just
//! `step` + persist, so:
//!
//! - the match is exhaustive — no silent fall-through, no busy-spin;
//! - every transition goes through `Session::transition_to`, i.e. is
//!   persisted to the store (PostgreSQL) before the next step starts;
//! - failures become `Failed` transitions instead of panics;
//! - any replica can re-enter the loop from `SessionStore::load_session`
//!   (crash, SIGTERM, rolling update) and only redo the step that was in
//!   flight.
//!
//! Human input never blocks: an `ask_human` call is recorded, answered with a
//! synthetic tool result, and the loop continues (see [`crate::human`]).
//! Later input (user messages, human answers) arrives through the session's
//! inbox, drained at agent-turn boundaries by [`SessionStore::deliver_inbox`].
//!
//! Cancellation (graceful shutdown, lost lease) is checked between steps and
//! raced against the in-flight step; since the pre-step state is already
//! persisted, abandoning a step is safe.

use std::sync::Arc;

use serde_json::json;
use tokio_util::sync::CancellationToken;
use tools::{FunctionCall, ToolCall};

use crate::agent::{AgentClient, AgentTurn};
use crate::chat::ChatMessage;
use crate::events::{EventBus, HarnessEvent};
use crate::human::{
    ASK_HUMAN_TOOL_NAME, MAX_HUMAN_REQUESTS_PER_RUN, limit_reached_tool_result,
    recorded_tool_result,
};
use crate::state::{HarnessState, Session};
use crate::store::{DbError, SessionStore};
use crate::tools::ToolRegistry;
use crate::validate::FinalAnswerValidator;

/// Everything a harness loop depends on. Cheap to clone (all handles).
#[derive(Clone)]
pub struct LoopContext {
    pub store: Arc<dyn SessionStore>,
    pub agent: Arc<dyn AgentClient>,
    pub tools: ToolRegistry,
    pub events: EventBus,
    /// Deployment-specific output contract (e.g. Cube YAML); `None` accepts
    /// any final answer.
    pub answer_validator: Option<Arc<dyn FinalAnswerValidator>>,
    /// Lease owner identity of this replica.
    pub owner: String,
}

/// Why a loop stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoopExit {
    /// Reached a terminal state with nothing left in the inbox.
    Finished,
    /// Cancelled (shutdown or lost lease). State is persisted; resumable.
    Cancelled,
    /// Another replica took over the session.
    LeaseLost,
    /// The store failed; the session stays resumable from its last
    /// persisted state.
    StoreError,
}

/// Drive `session` until it is terminal with an empty inbox, or cancelled.
/// The caller must hold the session's lease for `ctx.owner`.
pub async fn run_harness_loop(
    mut session: Session,
    ctx: &LoopContext,
    cancel: &CancellationToken,
) -> LoopExit {
    let mut human_requests = 0usize;
    loop {
        if cancel.is_cancelled() {
            return LoopExit::Cancelled;
        }

        // Pull queued input (user messages, human answers) at a safe point:
        // never between a tool call and its result.
        if session.current_state.accepts_input() {
            let from = session.current_state.clone();
            match ctx.store.deliver_inbox(&mut session, &ctx.owner).await {
                Ok(0) => {}
                Ok(_) => {
                    if from != session.current_state {
                        // A finished session reopened: that's a new run.
                        human_requests = 0;
                        ctx.events.publish(
                            &session.session_id,
                            HarnessEvent::StateChanged {
                                from,
                                to: session.current_state.clone(),
                            },
                        );
                    }
                }
                Err(e) => return store_failure(&session, e),
            }
        }

        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => return LoopExit::Cancelled,
            next = step(&mut session, ctx, &mut human_requests) => next,
        };
        let Some(next) = next else {
            return LoopExit::Finished;
        };

        let from = session.current_state.clone();
        if let Err(e) = session
            .transition_to(next.clone(), ctx.store.as_ref(), &ctx.owner)
            .await
        {
            return store_failure(&session, e);
        }
        ctx.events.publish(
            &session.session_id,
            HarnessEvent::StateChanged { from, to: next },
        );
    }
}

fn store_failure(session: &Session, e: DbError) -> LoopExit {
    match e {
        DbError::LeaseLost(_) => {
            eprintln!(
                "harness: lease on session `{}` lost; stopping here",
                session.session_id
            );
            LoopExit::LeaseLost
        }
        e => {
            eprintln!(
                "harness: failed to persist session `{}`: {e}",
                session.session_id
            );
            LoopExit::StoreError
        }
    }
}

/// Do one unit of work. Returns `Some(next_state)` or `None` when the
/// session has reached a terminal state.
async fn step(
    session: &mut Session,
    ctx: &LoopContext,
    human_requests: &mut usize,
) -> Option<HarnessState> {
    match session.current_state.clone() {
        HarnessState::Initialized => Some(HarnessState::AwaitingAgent),

        HarnessState::AwaitingAgent => match ctx.agent.complete(&session.context_memory).await {
            Ok(AgentTurn::ToolCall {
                call_id,
                name,
                arguments,
            }) => {
                session
                    .context_memory
                    .push(ChatMessage::assistant_with_tools(vec![function_call(
                        &call_id, &name, &arguments,
                    )]));
                Some(HarnessState::ExecutingTool {
                    tool_call_id: call_id,
                    tool_name: name,
                    arguments,
                })
            }
            Ok(AgentTurn::RequestHuman { call_id, prompt }) => {
                // Keep the tool-call/tool-result pair intact for the model.
                session
                    .context_memory
                    .push(ChatMessage::assistant_with_tools(vec![function_call(
                        &call_id,
                        ASK_HUMAN_TOOL_NAME,
                        &json!({ "question": prompt }),
                    )]));
                let result = if *human_requests >= MAX_HUMAN_REQUESTS_PER_RUN {
                    limit_reached_tool_result()
                } else {
                    match ctx
                        .store
                        .insert_human_request(&session.session_id, &call_id, &prompt)
                        .await
                    {
                        Ok(request) => {
                            *human_requests += 1;
                            ctx.events.publish(
                                &session.session_id,
                                HarnessEvent::HumanInputRequested {
                                    request_id: request.id,
                                    prompt: prompt.clone(),
                                },
                            );
                            recorded_tool_result(request.id)
                        }
                        // The request is part of the output contract: losing
                        // it silently is worse than failing the session.
                        Err(e) => {
                            return Some(HarnessState::Failed {
                                reason: format!("failed to record human input request: {e}"),
                            });
                        }
                    }
                };
                session.context_memory.push(ChatMessage::tool(
                    &call_id,
                    ASK_HUMAN_TOOL_NAME,
                    &tools::text_result(result),
                ));
                Some(HarnessState::AwaitingAgent)
            }
            Ok(AgentTurn::FinalAnswer { text }) => {
                session
                    .context_memory
                    .push(ChatMessage::assistant(text.clone()));
                // The output contract is enforced here, mechanically: the
                // agent can ignore the prompt's format rules, but it cannot
                // complete with an answer the validator rejects.
                match ctx.answer_validator.as_deref() {
                    Some(validator) => match validator.validate(&text) {
                        Ok(()) => Some(HarnessState::Completed),
                        Err(reason) => Some(HarnessState::Failed { reason }),
                    },
                    None => Some(HarnessState::Completed),
                }
            }
            Err(e) => Some(HarnessState::Failed {
                reason: e.to_string(),
            }),
        },

        HarnessState::ExecutingTool {
            tool_call_id,
            tool_name,
            arguments,
        } => {
            ctx.events.publish(
                &session.session_id,
                HarnessEvent::ToolCallStarted {
                    call_id: tool_call_id.clone(),
                    name: tool_name.clone(),
                    arguments: arguments.clone(),
                },
            );
            let result = ctx.tools.dispatch(&tool_name, &arguments).await;
            ctx.events.publish(
                &session.session_id,
                HarnessEvent::ToolCallFinished {
                    call_id: tool_call_id.clone(),
                    name: tool_name.clone(),
                    is_error: result.is_error.unwrap_or(false),
                    summary: result.to_string(),
                },
            );
            session
                .context_memory
                .push(ChatMessage::tool(&tool_call_id, &tool_name, &result));
            Some(HarnessState::AwaitingAgent)
        }

        // Terminal states.
        HarnessState::Completed | HarnessState::Failed { .. } => None,
    }
}

fn function_call(call_id: &str, name: &str, arguments: &serde_json::Value) -> ToolCall {
    ToolCall {
        tool_type: "function".to_string(),
        id: Some(call_id.to_string()),
        function: FunctionCall {
            name: name.to_string(),
            description: None,
            parameters: arguments.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AgentError, MockAgent};
    use crate::chat::ChatRole;
    use crate::human::RequestStatus;
    use crate::store::{MemoryStore, SessionMeta};
    use async_trait::async_trait;
    use std::time::Duration;

    const OWNER: &str = "test-owner";

    async fn setup(agent: Arc<dyn AgentClient>) -> (Arc<MemoryStore>, LoopContext) {
        let store = Arc::new(MemoryStore::default());
        store
            .create_session(&Session::new("test"), &SessionMeta::default())
            .await
            .unwrap();
        assert!(store.try_acquire_lease("test", OWNER).await.unwrap());
        let tools = ToolRegistry::with_python(
            std::env::temp_dir().join(format!("hiltop-engine-test-{}", std::process::id())),
        )
        .unwrap();
        let ctx = LoopContext {
            store: store.clone(),
            agent,
            tools,
            events: EventBus::new(store.clone()),
            answer_validator: None,
            owner: OWNER.to_string(),
        };
        (store, ctx)
    }

    /// Run a loop and return the exit + persisted final session.
    async fn run(store: &MemoryStore, ctx: &LoopContext) -> (LoopExit, Session) {
        let session = store.load_session("test").await.unwrap();
        let exit = run_harness_loop(session, ctx, &CancellationToken::new()).await;
        (exit, store.load_session("test").await.unwrap())
    }

    #[tokio::test]
    async fn final_answer_completes() {
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![AgentTurn::FinalAnswer {
            text: "all done".to_string(),
        }])))
        .await;
        let (exit, final_session) = run(&store, &ctx).await;

        assert_eq!(exit, LoopExit::Finished);
        assert_eq!(final_session.current_state, HarnessState::Completed);
        assert!(
            final_session
                .context_memory
                .iter()
                .any(|m| m.content.as_deref() == Some("all done"))
        );
    }

    #[tokio::test]
    async fn agent_error_fails_gracefully() {
        let (store, ctx) = setup(Arc::new(crate::agent::UnconfiguredAgent)).await;
        let (_, final_session) = run(&store, &ctx).await;

        match final_session.current_state {
            HarnessState::Failed { reason } => assert!(reason.contains("no AgentClient")),
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn tool_call_round_trips_through_python_sandbox() {
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![
            AgentTurn::ToolCall {
                call_id: "call-1".to_string(),
                name: "execute_python".to_string(),
                arguments: json!({ "code": "40 + 2" }),
            },
            AgentTurn::FinalAnswer {
                text: "computed".to_string(),
            },
        ])))
        .await;
        let mut rx = ctx.events.subscribe();
        let (_, final_session) = run(&store, &ctx).await;

        assert_eq!(final_session.current_state, HarnessState::Completed);
        // The tool result (last-expression repr of 42) landed in context.
        assert!(
            final_session
                .context_memory
                .iter()
                .any(|m| m.role == ChatRole::Tool
                    && m.content.as_deref().unwrap_or_default().contains("42"))
        );

        // Live notifications were broadcast...
        let mut saw_tool_call = false;
        while let Ok(envelope) = rx.try_recv() {
            if matches!(envelope.event, HarnessEvent::ToolCallStarted { ref name, .. } if name == "execute_python")
            {
                saw_tool_call = true;
            }
        }
        assert!(saw_tool_call, "expected a ToolCallStarted event");

        // ...and the audit log has the full history (writer is async).
        let mut history = Vec::new();
        for _ in 0..50 {
            history = store.list_events("test").await.unwrap();
            if history
                .iter()
                .any(|e| matches!(e.event, HarnessEvent::ToolCallStarted { .. }))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(history.iter().any(|e| matches!(
            e.event,
            HarnessEvent::ToolCallStarted { ref name, .. } if name == "execute_python"
        )));
        assert!(
            history
                .iter()
                .any(|e| matches!(e.event, HarnessEvent::StateChanged { .. }))
        );
    }

    #[tokio::test]
    async fn human_request_is_recorded_and_loop_continues() {
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![
            AgentTurn::RequestHuman {
                call_id: "ask-1".to_string(),
                prompt: "1. does amount include tax? (default: no)".to_string(),
            },
            AgentTurn::FinalAnswer {
                text: "proceeded".to_string(),
            },
        ])))
        .await;

        // No waiting: a generous bound proves it never blocks on a human.
        let (exit, final_session) = tokio::time::timeout(Duration::from_secs(5), run(&store, &ctx))
            .await
            .expect("loop must not block on human input");
        assert_eq!(exit, LoopExit::Finished);
        assert_eq!(final_session.current_state, HarnessState::Completed);

        // The ask_human call and its synthetic result form a valid pair.
        let ctxm = &final_session.context_memory;
        let call_idx = ctxm
            .iter()
            .position(|m| {
                m.tool_calls.as_ref().is_some_and(|c| {
                    c[0].function.name == ASK_HUMAN_TOOL_NAME && c[0].id.as_deref() == Some("ask-1")
                })
            })
            .expect("assistant ask_human call in context");
        let result = &ctxm[call_idx + 1];
        assert_eq!(result.role, ChatRole::Tool);
        assert_eq!(result.tool_call_id.as_deref(), Some("ask-1"));
        assert!(result.content.as_deref().unwrap().contains("recorded"));

        let requests = store.list_human_requests("test").await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].status, RequestStatus::Open);
        assert!(requests[0].prompt.contains("tax"));
    }

    #[tokio::test]
    async fn human_requests_are_capped_per_run() {
        let ask = |i: usize| AgentTurn::RequestHuman {
            call_id: format!("ask-{i}"),
            prompt: format!("question {i}"),
        };
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![
            ask(1),
            ask(2),
            ask(3),
            AgentTurn::FinalAnswer {
                text: "done".to_string(),
            },
        ])))
        .await;
        let (_, final_session) = run(&store, &ctx).await;
        assert_eq!(final_session.current_state, HarnessState::Completed);
        assert_eq!(
            store.list_human_requests("test").await.unwrap().len(),
            MAX_HUMAN_REQUESTS_PER_RUN
        );
        assert!(final_session.context_memory.iter().any(|m| {
            m.content
                .as_deref()
                .unwrap_or_default()
                .contains("NOT recorded")
        }));
    }

    #[tokio::test]
    async fn answer_reopens_a_finished_session_from_persisted_state() {
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![
            AgentTurn::RequestHuman {
                call_id: "ask-1".to_string(),
                prompt: "tax?".to_string(),
            },
            AgentTurn::FinalAnswer {
                text: "v1".to_string(),
            },
            AgentTurn::FinalAnswer {
                text: "v2".to_string(),
            },
        ])))
        .await;
        let (_, first) = run(&store, &ctx).await;
        assert_eq!(first.current_state, HarnessState::Completed);
        let len_after_first_run = first.context_memory.len();

        let request = store.list_human_requests("test").await.unwrap()[0].clone();
        store
            .answer_human_request("test", request.id, "amounts exclude tax")
            .await
            .unwrap();

        // Resume from Postgres-equivalent state: only the new work happens.
        let (exit, second) = run(&store, &ctx).await;
        assert_eq!(exit, LoopExit::Finished);
        assert_eq!(second.current_state, HarnessState::Completed);
        let new = &second.context_memory[len_after_first_run..];
        assert_eq!(new.len(), 2, "answer + revised final answer only: {new:?}");
        assert_eq!(new[0].role, ChatRole::User);
        assert!(
            new[0]
                .content
                .as_deref()
                .unwrap()
                .contains("amounts exclude tax")
        );
        assert_eq!(new[1].content.as_deref(), Some("v2"));
    }

    /// Agent that never answers (until cancelled).
    struct HangingAgent;

    #[async_trait]
    impl AgentClient for HangingAgent {
        async fn complete(&self, _: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn cancellation_stops_the_loop_and_leaves_it_resumable() {
        let (store, ctx) = setup(Arc::new(HangingAgent)).await;
        let session = store.load_session("test").await.unwrap();
        let cancel = CancellationToken::new();
        let task = {
            let ctx = ctx.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move { run_harness_loop(session, &ctx, &cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
        let exit = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("loop must stop promptly on cancel")
            .unwrap();
        assert_eq!(exit, LoopExit::Cancelled);
        let persisted = store.load_session("test").await.unwrap();
        assert_eq!(persisted.current_state, HarnessState::AwaitingAgent);
        assert!(!persisted.current_state.is_terminal());
    }

    #[tokio::test]
    async fn lost_lease_stops_the_loop() {
        let (store, ctx) = setup(Arc::new(MockAgent::new(vec![]))).await;
        store.release_lease("test", OWNER).await.unwrap();
        assert!(
            store
                .try_acquire_lease("test", "someone-else")
                .await
                .unwrap()
        );
        let (exit, persisted) = run(&store, &ctx).await;
        assert_eq!(exit, LoopExit::LeaseLost);
        assert_eq!(persisted.current_state, HarnessState::Initialized);
    }
}
