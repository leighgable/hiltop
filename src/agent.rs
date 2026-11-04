//! The agent client abstraction. The harness talks to the LLM only through
//! this trait, so swapping providers (or faking one in tests) doesn't touch
//! the state machine.

use std::error::Error;
use std::fmt;

use async_trait::async_trait;
use serde_json::Value;

use crate::chat::ChatMessage;

/// One turn of the agent: either it wants a tool run, it wants a human, or
/// it's done.
#[derive(Debug, Clone, PartialEq)]
pub enum AgentTurn {
    /// Run `name` with `arguments`, then come back to the agent with the result.
    ToolCall {
        call_id: String,
        name: String,
        arguments: Value,
    },
    /// Block (up to the approval timeout) for a human decision on `prompt`.
    RequestHuman {
        prompt: String,
    },
    /// Final answer: no more tool calls, wrap up.
    FinalAnswer {
        text: String,
    },
}

#[derive(Debug)]
pub struct AgentError(pub String);

impl fmt::Display for AgentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "agent error: {}", self.0)
    }
}

impl Error for AgentError {}

#[async_trait]
pub trait AgentClient: Send + Sync {
    async fn complete(&self, context: &[ChatMessage]) -> Result<AgentTurn, AgentError>;
}

/// Placeholder until a real LLM client is wired in. Returns an error so the
/// harness transitions to `Failed` instead of looping forever.
pub struct UnconfiguredAgent;

#[async_trait]
impl AgentClient for UnconfiguredAgent {
    async fn complete(&self, _context: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
        Err(AgentError("no AgentClient configured".to_string()))
    }
}

#[cfg(test)]
pub(crate) struct MockAgent {
    pub turns: std::sync::Mutex<std::collections::VecDeque<AgentTurn>>,
}

#[cfg(test)]
impl MockAgent {
    pub(crate) fn new(turns: Vec<AgentTurn>) -> Self {
        Self {
            turns: std::sync::Mutex::new(turns.into_iter().collect()),
        }
    }
}

#[cfg(test)]
#[async_trait]
impl AgentClient for MockAgent {
    async fn complete(&self, _context: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
        Ok(self
            .turns
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| AgentTurn::FinalAnswer {
                text: "(mock agent done)".to_string(),
            }))
    }
}
