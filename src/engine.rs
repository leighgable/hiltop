//! The harness state machine.
//!
//! Design: one [`step`] performs exactly one unit of work and returns the
//! *next* state (or `None` for terminal states). [`run_harness_loop`] is just
//! `step` + persist, so:
//!
//! - the match is exhaustive — no silent fall-through, no busy-spin;
//! - every transition goes through `Session::transition_to`, i.e. is persisted;
//! - failures become `Failed` transitions instead of panics;
//! - the loop can be re-entered from `DbPool::load_session` after a crash.
//!
//! Human approval uses a single-flight broker with a timeout: if nobody
//! answers, the loop injects a timeout note and continues on its own.

use std::sync::Arc;
use std::time::Duration;

use tools::{FunctionCall, ToolCall};

use crate::agent::{AgentClient, AgentTurn};
use crate::approval::{ApprovalBroker, wait_for_decision};
use crate::chat::ChatMessage;
use crate::db::DbPool;
use crate::events::{EventBus, HarnessEvent};
use crate::state::{HarnessState, Session};
use crate::tools::ToolRegistry;
use crate::validate::FinalAnswerValidator;

/// Drive `session` until a terminal state (`Completed` / `Failed`).
///
/// `answer_validator` is deployment-specific (e.g. Cube YAML contract);
/// `None` accepts any final answer.
// The arg list is the loop's full dependency set; bundling it into a
// context struct would just move the names around.
#[allow(clippy::too_many_arguments)]
pub async fn run_harness_loop(
    mut session: Session,
    db: DbPool,
    agent: Arc<dyn AgentClient>,
    tools: ToolRegistry,
    broker: ApprovalBroker,
    events: EventBus,
    approval_timeout: Duration,
    answer_validator: Option<Arc<dyn FinalAnswerValidator>>,
) {
    loop {
        let Some(next) = step(
            &mut session,
            agent.as_ref(),
            &tools,
            &broker,
            &events,
            approval_timeout,
            answer_validator.as_deref(),
        )
        .await
        else {
            break;
        };
        let from = session.current_state.clone();
        if let Err(e) = session.transition_to(next.clone(), &db).await {
            eprintln!(
                "harness: failed to persist transition for session `{}`: {e}",
                session.session_id
            );
            break;
        }
        events.publish(
            &session.session_id,
            HarnessEvent::StateChanged { from, to: next },
        );
    }
}

/// Do one unit of work. Returns `Some(next_state)` or `None` when the
/// session has reached a terminal state.
async fn step(
    session: &mut Session,
    agent: &dyn AgentClient,
    tools: &ToolRegistry,
    broker: &ApprovalBroker,
    events: &EventBus,
    approval_timeout: Duration,
    answer_validator: Option<&dyn FinalAnswerValidator>,
) -> Option<HarnessState> {
    match session.current_state.clone() {
        HarnessState::Initialized => Some(HarnessState::AwaitingAgent),

        HarnessState::AwaitingAgent => match agent.complete(&session.context_memory).await {
            Ok(AgentTurn::ToolCall {
                call_id,
                name,
                arguments,
            }) => {
                session.context_memory.push(ChatMessage::assistant_with_tools(
                    vec![ToolCall {
                        tool_type: "function".to_string(),
                        id: Some(call_id.clone()),
                        function: FunctionCall {
                            name: name.clone(),
                            description: None,
                            parameters: arguments.clone(),
                        },
                    }],
                ));
                Some(HarnessState::ExecutingTool {
                    tool_call_id: call_id,
                    tool_name: name,
                    arguments,
                })
            }
            Ok(AgentTurn::RequestHuman { prompt }) => {
                session
                    .context_memory
                    .push(ChatMessage::assistant(format!("Requesting human approval: {prompt}")));
                Some(HarnessState::AwaitingHumanApproval { prompt })
            }
            Ok(AgentTurn::FinalAnswer { text }) => {
                session.context_memory.push(ChatMessage::assistant(text.clone()));
                // The output contract is enforced here, mechanically: the
                // agent can ignore the prompt's format rules, but it cannot
                // complete with an answer the validator rejects.
                match answer_validator {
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
            events.publish(
                &session.session_id,
                HarnessEvent::ToolCallStarted {
                    call_id: tool_call_id.clone(),
                    name: tool_name.clone(),
                    arguments: arguments.clone(),
                },
            );
            let result = tools.dispatch(&tool_name, &arguments).await;
            events.publish(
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

        HarnessState::AwaitingHumanApproval { prompt } => {
            events.publish(
                &session.session_id,
                HarnessEvent::HumanApprovalRequested {
                    prompt: prompt.clone(),
                },
            );
            let decision = wait_for_decision(broker, &session.session_id, &prompt, approval_timeout).await;
            events.publish(
                &session.session_id,
                HarnessEvent::HumanDecision {
                    prompt: prompt.clone(),
                    decision: decision.clone(),
                },
            );
            session.context_memory.push(ChatMessage::user(format!(
                "Human decision on \"{prompt}\": {}",
                decision.summary()
            )));
            Some(HarnessState::AwaitingAgent)
        }

        // Terminal states.
        HarnessState::Completed | HarnessState::Failed { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::MockAgent;
    use serde_json::json;

    /// Run a loop against a shared db and return the persisted final session.
    async fn run_and_load(
        db: DbPool,
        agent: Arc<dyn AgentClient>,
        tools: ToolRegistry,
        broker: ApprovalBroker,
        events: EventBus,
        timeout: Duration,
    ) -> Session {
        let session = db.load_session("test").await.unwrap();
        run_harness_loop(session, db.clone(), agent, tools, broker, events, timeout, None).await;
        db.load_session("test").await.unwrap()
    }

    async fn setup() -> (DbPool, ToolRegistry, ApprovalBroker, EventBus) {
        let db = DbPool::in_memory().unwrap();
        let session = Session::new("test");
        db.save_state("test", &session.current_state, &session.context_memory)
            .await
            .unwrap();
        let tools = ToolRegistry::with_python(
            std::env::temp_dir().join(format!("hiltop-engine-test-{}", std::process::id())),
        )
        .unwrap();
        let events = EventBus::new(db.clone());
        (db, tools, ApprovalBroker::new(), events)
    }

    #[tokio::test]
    async fn final_answer_completes() {
        let (db, tools, broker, events) = setup().await;
        let final_session = run_and_load(
            db,
            Arc::new(MockAgent::new(vec![AgentTurn::FinalAnswer {
                text: "all done".to_string(),
            }])),
            tools,
            broker,
            events,
            Duration::from_millis(100),
        )
        .await;

        assert_eq!(final_session.current_state, HarnessState::Completed);
        assert!(final_session
            .context_memory
            .iter()
            .any(|m| m.content.as_deref() == Some("all done")));
    }

    #[tokio::test]
    async fn agent_error_fails_gracefully() {
        let (db, tools, broker, events) = setup().await;
        let final_session = run_and_load(
            db,
            Arc::new(crate::agent::UnconfiguredAgent),
            tools,
            broker,
            events,
            Duration::from_millis(100),
        )
        .await;

        match final_session.current_state {
            HarnessState::Failed { reason } => assert!(reason.contains("no AgentClient")),
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn tool_call_round_trips_through_python_sandbox() {
        let (db, tools, broker, events) = setup().await;
        let mut rx = events.subscribe();
        let final_session = run_and_load(
            db.clone(),
            Arc::new(MockAgent::new(vec![
                AgentTurn::ToolCall {
                    call_id: "call-1".to_string(),
                    name: "execute_python".to_string(),
                    arguments: json!({ "code": "40 + 2" }),
                },
                AgentTurn::FinalAnswer {
                    text: "computed".to_string(),
                },
            ])),
            tools,
            broker,
            events,
            Duration::from_millis(100),
        )
        .await;

        assert_eq!(final_session.current_state, HarnessState::Completed);
        // The tool result (last-expression repr of 42) landed in context.
        assert!(final_session
            .context_memory
            .iter()
            .any(|m| m.role == crate::chat::ChatRole::Tool
                && m.content.as_deref().unwrap_or_default().contains("42")));

        // Live notifications were broadcast...
        let mut saw_tool_call = false;
        while let Ok(envelope) = rx.try_recv() {
            if matches!(envelope.event, HarnessEvent::ToolCallStarted { ref name, .. } if name == "execute_python")
            {
                saw_tool_call = true;
            }
        }
        assert!(saw_tool_call, "expected a ToolCallStarted event");

        // ...and the audit log in the database has the full history.
        let history = db.list_events("test").await.unwrap();
        assert!(history.iter().any(|e| matches!(
            e.event,
            HarnessEvent::ToolCallStarted { ref name, .. } if name == "execute_python"
        )));
        assert!(history
            .iter()
            .any(|e| matches!(e.event, HarnessEvent::StateChanged { .. })));
    }

    #[tokio::test]
    async fn human_timeout_lets_the_loop_continue() {
        let (db, tools, broker, events) = setup().await;
        let final_session = run_and_load(
            db,
            Arc::new(MockAgent::new(vec![
                AgentTurn::RequestHuman {
                    prompt: "ok to continue?".to_string(),
                },
                AgentTurn::FinalAnswer {
                    text: "proceeded".to_string(),
                },
            ])),
            tools,
            broker,
            events,
            Duration::from_millis(100),
        )
        .await;

        assert_eq!(final_session.current_state, HarnessState::Completed);
        assert!(final_session.context_memory.iter().any(|m| m
            .content
            .as_deref()
            .unwrap_or_default()
            .contains("proceeding automatically")));
    }
}
