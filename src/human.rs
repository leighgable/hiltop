//! Non-blocking human-in-the-loop.
//!
//! When the agent calls the `ask_human` pseudo-tool, the harness does **not**
//! wait. It records the question as a [`HumanInputRequest`] (persisted by the
//! [`crate::store::SessionStore`]), answers the tool call with a synthetic
//! "recorded, proceed with your defaults" result, and the loop carries on.
//! Every request is appended to the session's API output
//! (`human_input_requests` / `needs_human_review`, see `server.rs`).
//!
//! A human may answer later via
//! `POST /sessions/{id}/human-requests/{request_id}/answer`. The answer is
//! queued on the session's inbox as a user message ([`answer_message`]) and
//! the session resumes from its persisted state — a running loop picks it up
//! at its next agent turn, a finished one is reopened.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Name of the pseudo-tool the model calls to raise a question. Intercepted
/// by the LLM client (never dispatched to the tool registry).
pub const ASK_HUMAN_TOOL_NAME: &str = "ask_human";

/// Upper bound on recorded `ask_human` calls per run of a session, matching
/// the prompt's "one batched ask, at most one follow-up". Further calls get a
/// "limit reached" result and are not recorded.
pub const MAX_HUMAN_REQUESTS_PER_RUN: usize = 2;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RequestStatus {
    Open,
    Answered,
    Dismissed,
}

impl RequestStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            RequestStatus::Open => "open",
            RequestStatus::Answered => "answered",
            RequestStatus::Dismissed => "dismissed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "open" => Some(RequestStatus::Open),
            "answered" => Some(RequestStatus::Answered),
            "dismissed" => Some(RequestStatus::Dismissed),
            _ => None,
        }
    }
}

/// One question the agent raised for a human.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HumanInputRequest {
    pub id: i64,
    pub session_id: String,
    /// The model's `ask_human` tool-call id (idempotency key per session).
    pub call_id: String,
    pub prompt: String,
    pub status: RequestStatus,
    pub answer: Option<String>,
    pub created_at: DateTime<Utc>,
    pub answered_at: Option<DateTime<Utc>>,
}

/// Synthetic tool result for a recorded `ask_human` call.
pub fn recorded_tool_result(request_id: i64) -> String {
    format!(
        "Question recorded for human review as request #{request_id}. It will be \
         returned to the operator together with your final output. No answer will \
         arrive during this run: do not wait and do not ask the same questions \
         again. Proceed now using your stated recommended defaults and finish \
         the task."
    )
}

/// Synthetic tool result once [`MAX_HUMAN_REQUESTS_PER_RUN`] is exhausted.
pub fn limit_reached_tool_result() -> String {
    "The limit of questions for the human in this run has been reached; this \
     question was NOT recorded. Do not ask again. Finish the task now using your \
     recommended defaults."
        .to_string()
}

/// The user message a human answer is delivered as.
pub fn answer_message(request_id: i64, prompt: &str, answer: &str) -> String {
    format!(
        "Human answer to your earlier question #{request_id} (\"{prompt}\"): {answer}\n\n\
         Revise your work where this answer changes your earlier defaults, then \
         produce the complete final answer again in the required format."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips() {
        for s in [
            RequestStatus::Open,
            RequestStatus::Answered,
            RequestStatus::Dismissed,
        ] {
            assert_eq!(RequestStatus::parse(s.as_str()), Some(s));
            assert_eq!(
                serde_json::to_value(s).unwrap(),
                serde_json::json!(s.as_str())
            );
        }
        assert_eq!(RequestStatus::parse("pending"), None);
    }

    #[test]
    fn synthetic_messages_carry_the_contract() {
        assert!(recorded_tool_result(7).contains("#7"));
        assert!(recorded_tool_result(7).contains("defaults"));
        assert!(limit_reached_tool_result().contains("NOT recorded"));
        let m = answer_message(3, "tax?", "no tax");
        assert!(m.contains("#3") && m.contains("tax?") && m.contains("no tax"));
    }
}
