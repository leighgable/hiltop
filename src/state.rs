use serde::{Deserialize, Serialize};
use std::fmt;

use crate::chat::ChatMessage;
use crate::store::{DbError, SessionStore};

/// The harness state machine. Human input is *not* a state: `ask_human` is
/// recorded and answered synthetically inside the `AwaitingAgent` step, so no
/// state ever waits on a person.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum HarnessState {
    Initialized,
    AwaitingAgent,
    ExecutingTool {
        tool_call_id: String,
        tool_name: String,
        arguments: serde_json::Value,
    },
    Completed,
    Failed {
        reason: String,
    },
}

impl HarnessState {
    /// Stable variant name, stored as `sessions.state_kind` for SQL filters.
    pub fn kind(&self) -> &'static str {
        match self {
            HarnessState::Initialized => "initialized",
            HarnessState::AwaitingAgent => "awaiting_agent",
            HarnessState::ExecutingTool { .. } => "executing_tool",
            HarnessState::Completed => "completed",
            HarnessState::Failed { .. } => "failed",
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, HarnessState::Completed | HarnessState::Failed { .. })
    }

    /// States at which queued inbox messages may be appended to the context
    /// without breaking a tool-call/tool-result pair.
    pub fn accepts_input(&self) -> bool {
        !matches!(self, HarnessState::ExecutingTool { .. })
    }
}

impl fmt::Display for HarnessState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HarnessState::ExecutingTool { tool_name, .. } => {
                write!(f, "executing_tool:{tool_name}")
            }
            other => write!(f, "{}", other.kind()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Session {
    pub session_id: String,
    pub current_state: HarnessState,
    pub context_memory: Vec<ChatMessage>,
}

impl Session {
    pub fn new(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            current_state: HarnessState::Initialized,
            context_memory: Vec::new(),
        }
    }

    /// Persist `next_state` (with the current context) and adopt it. Only
    /// succeeds while `owner` holds the session's lease
    /// ([`DbError::LeaseLost`] otherwise).
    pub async fn transition_to(
        &mut self,
        next_state: HarnessState,
        store: &dyn SessionStore,
        owner: &str,
    ) -> Result<(), DbError> {
        store
            .save_state(&self.session_id, owner, &next_state, &self.context_memory)
            .await?;
        self.current_state = next_state;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_and_predicates() {
        assert_eq!(HarnessState::AwaitingAgent.kind(), "awaiting_agent");
        assert!(HarnessState::Completed.is_terminal());
        assert!(HarnessState::Failed { reason: "x".into() }.is_terminal());
        assert!(!HarnessState::AwaitingAgent.is_terminal());
        let exec = HarnessState::ExecutingTool {
            tool_call_id: "c".into(),
            tool_name: "t".into(),
            arguments: serde_json::Value::Null,
        };
        assert!(!exec.accepts_input());
        assert_eq!(exec.to_string(), "executing_tool:t");
        assert!(HarnessState::Completed.accepts_input());
    }
}
