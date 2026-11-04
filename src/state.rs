use serde::{Deserialize, Serialize};
use std::fmt;

use crate::chat::ChatMessage;
use crate::db::{DbError, DbPool};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum HarnessState {
    Initialized,
    AwaitingAgent,
    ExecutingTool {
        tool_call_id: String,
        tool_name: String,
        arguments: serde_json::Value,
    },
    AwaitingHumanApproval { prompt: String },
    IngestingData,
    Completed,
    Failed { reason: String },
}

impl fmt::Display for HarnessState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HarnessState::Initialized => write!(f, "initialized"),
            HarnessState::AwaitingAgent => write!(f, "awaiting_agent"),
            HarnessState::ExecutingTool { tool_name, .. } => {
                write!(f, "executing_tool:{tool_name}")
            }
            HarnessState::AwaitingHumanApproval { .. } => write!(f, "awaiting_human_approval"),
            HarnessState::IngestingData => write!(f, "ingesting_data"),
            HarnessState::Completed => write!(f, "completed"),
            HarnessState::Failed { .. } => write!(f, "failed"),
        }
    }
}

#[derive(Clone)]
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
}

impl Session {
    pub async fn transition_to(
        &mut self,
        next_state: HarnessState,
        db: &DbPool,
    ) -> Result<(), DbError> {
        db.save_state(&self.session_id, &next_state, &self.context_memory)
            .await?;

        self.current_state = next_state;
        Ok(())
    }
}
