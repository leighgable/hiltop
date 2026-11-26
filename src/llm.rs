//! OpenAI-compatible LLM client implementing [`AgentClient`].
//!
//! Configured entirely from the environment at container *runtime* — nothing
//! is baked into the docker image:
//!
//! - `HILTOP_LLM_BASE_URL` — everything up to and excluding
//!   `/chat/completions`, e.g. `https://api.openai.com/v1`,
//!   `http://host.docker.internal:11434/v1` (Ollama), or
//!   `https://<resource>.openai.azure.com/openai/v1` (Azure OpenAI / AI
//!   Foundry, OpenAI-compatible surface).
//! - `HILTOP_LLM_API_KEY` — sent as `Authorization: Bearer`. Optional: local
//!   providers (Ollama, LM Studio) typically ignore auth entirely.
//! - `HILTOP_LLM_MODEL` — model name to send in the request body.
//! - `HILTOP_LLM_TIMEOUT_SECS` — per-request timeout (default 120).
//!
//! If `HILTOP_LLM_BASE_URL` is unset the client stays unconfigured and
//! `server.rs` falls back to `UnconfiguredAgent` (sessions fail loudly
//! instead of silently hitting some default provider).

use std::env;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tools::ToolSchema;

use crate::agent::{AgentClient, AgentError, AgentTurn};
use crate::chat::{ChatMessage, ChatRole};

/// Pseudo-tool the model calls to hand a question to the human operator.
/// Intercepted by the client and mapped to [`AgentTurn::RequestHuman`] — it
/// is never sent to the tool registry. Function-calling is a much more
/// reliable channel for this than asking the model for a special output
/// format.
pub use crate::human::ASK_HUMAN_TOOL_NAME;

/// Tool schema advertised to the model for `ask_human`.
fn ask_human_tool_schema() -> ToolSchema {
    ToolSchema {
        tool_type: "function".to_string(),
        function: tools::FunctionCall {
            name: ASK_HUMAN_TOOL_NAME.to_string(),
            description: Some(
                "Raise a question for the human operator, in natural language, \
                 when a modeling decision cannot be resolved by inspecting the \
                 data. Non-blocking: the question is recorded and returned to \
                 the operator together with your final output; no answer will \
                 arrive during this run, so continue immediately with your \
                 recommended defaults. Batch all open questions into ONE call, \
                 numbered, each with your recommended default."
                    .to_string(),
            ),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "question": {
                        "type": "string",
                        "description": "The full question for the human, in natural language."
                    }
                },
                "required": ["question"]
            }),
        },
    }
}

/// Runtime configuration for the OpenAI-compatible client.
pub struct OpenAiConfig {
    pub base_url: String,
    pub api_key: Option<String>,
    pub model: String,
    pub timeout: Duration,
}

impl OpenAiConfig {
    /// Load config from the environment. Returns `Ok(None)` when
    /// `HILTOP_LLM_BASE_URL` is unset (client intentionally unconfigured).
    pub fn from_env() -> Result<Option<Self>, String> {
        let Ok(base_url) = env::var("HILTOP_LLM_BASE_URL") else {
            return Ok(None);
        };
        let base_url = base_url.trim_end_matches('/').to_string();

        let model = env::var("HILTOP_LLM_MODEL").map_err(|_| {
            "HILTOP_LLM_MODEL is required when HILTOP_LLM_BASE_URL is set".to_string()
        })?;
        let api_key = api_key_from_env();
        let timeout = env::var("HILTOP_LLM_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(120));

        Ok(Some(Self {
            base_url,
            api_key,
            model,
            timeout,
        }))
    }
}

/// API key from `HILTOP_LLM_API_KEY`, falling back to the file named by
/// `HILTOP_LLM_API_KEY_FILE` (trimmed). Returns `None` when neither is set.
fn api_key_from_env() -> Option<String> {
    if let Some(key) = env::var("HILTOP_LLM_API_KEY")
        .ok()
        .filter(|k| !k.is_empty())
    {
        return Some(key);
    }
    let path = env::var("HILTOP_LLM_API_KEY_FILE").ok()?;
    let key = std::fs::read_to_string(path).ok()?;
    let key = key.trim().to_string();
    (!key.is_empty()).then_some(key)
}

/// `AgentClient` backed by any OpenAI-compatible `/chat/completions`
/// endpoint.
pub struct OpenAiClient {
    http: reqwest::Client,
    url: String,
    api_key: Option<String>,
    model: String,
    /// Tool schemas advertised to the model on every request.
    tools: Vec<ToolSchema>,
}

impl OpenAiClient {
    pub fn new(config: OpenAiConfig, tools: Vec<ToolSchema>) -> Result<Self, AgentError> {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|e| AgentError(format!("building HTTP client: {e}")))?;
        Ok(Self {
            http,
            url: format!("{}/chat/completions", config.base_url),
            api_key: config.api_key,
            model: config.model,
            tools,
        })
    }
}

#[async_trait]
impl AgentClient for OpenAiClient {
    async fn complete(&self, context: &[ChatMessage]) -> Result<AgentTurn, AgentError> {
        let mut tools = self.tools.clone();
        tools.push(ask_human_tool_schema());
        let request = ChatCompletionRequest {
            model: &self.model,
            messages: context.iter().map(ApiMessage::from).collect(),
            tools: &tools,
        };

        let mut builder = self.http.post(&self.url).json(&request);
        if let Some(key) = &self.api_key {
            builder = builder.bearer_auth(key);
        }

        let response = builder
            .send()
            .await
            .map_err(|e| AgentError(format!("POST {} failed: {e}", self.url)))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            let snippet: String = body.chars().take(500).collect();
            return Err(AgentError(format!(
                "LLM request failed ({status}): {snippet}"
            )));
        }

        let completion: ChatCompletionResponse = response
            .json()
            .await
            .map_err(|e| AgentError(format!("decoding LLM response: {e}")))?;

        let Some(choice) = completion.choices.into_iter().next() else {
            return Err(AgentError("LLM returned no choices".to_string()));
        };

        // A call to the `ask_human` pseudo-tool becomes a (non-blocking)
        // human-input turn; everything else stays a regular tool call.
        if let Some(turn) = ask_human_turn(&choice.message) {
            return Ok(turn);
        }

        to_agent_turn(choice.message)
    }
}

/// Map a leading `ask_human` call to [`AgentTurn::RequestHuman`], keeping the
/// call id so the harness can answer it with a matching tool result.
fn ask_human_turn(message: &ResponseMessage) -> Option<AgentTurn> {
    let call = message
        .tool_calls
        .as_ref()
        .and_then(|calls| calls.first())
        .filter(|call| call.function.name == ASK_HUMAN_TOOL_NAME)?;
    let prompt = serde_json::from_str::<Value>(&call.function.arguments)
        .ok()
        .and_then(|args| args.get("question").and_then(Value::as_str).map(String::from))
        .unwrap_or_else(|| "The agent has a question for you.".to_string());
    Some(AgentTurn::RequestHuman {
        call_id: call.id.clone(),
        prompt,
    })
}

/// Convert the model's reply into the single-turn contract the engine
/// expects. Parallel tool calls are not supported by the harness loop: if the
/// model emits several we take the first and drop the rest (a note is logged).
fn to_agent_turn(message: ResponseMessage) -> Result<AgentTurn, AgentError> {
    if let Some(calls) = message.tool_calls.filter(|c| !c.is_empty()) {
        if calls.len() > 1 {
            eprintln!(
                "llm: model returned {} parallel tool calls; harness runs one per turn, using the first",
                calls.len()
            );
        }
        let call = &calls[0];
        let arguments: Value = serde_json::from_str(&call.function.arguments).map_err(|e| {
            AgentError(format!(
                "tool call '{}' has invalid JSON arguments: {e}",
                call.function.name
            ))
        })?;
        return Ok(AgentTurn::ToolCall {
            call_id: call.id.clone(),
            name: call.function.name.clone(),
            arguments,
        });
    }

    match message.content {
        Some(text) => Ok(AgentTurn::FinalAnswer { text }),
        None => Err(AgentError(
            "LLM returned neither content nor tool calls".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Wire format
// ---------------------------------------------------------------------------

/// OpenAI rejects unknown fields on some providers; keep the request DTOs
/// minimal and exactly shaped, rather than reusing `ChatMessage` verbatim
/// (its `ToolCall.function.parameters` is a `Value`, but the API wants
/// `arguments` as a JSON *string*).
#[derive(Serialize)]
struct ChatCompletionRequest<'a> {
    model: &'a str,
    messages: Vec<ApiMessage>,
    #[serde(skip_serializing_if = "slice_is_empty")]
    tools: &'a [ToolSchema],
}

fn slice_is_empty(tools: &[ToolSchema]) -> bool {
    tools.is_empty()
}

#[derive(Serialize)]
struct ApiMessage {
    role: ChatRole,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<ApiToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
}

impl From<&ChatMessage> for ApiMessage {
    fn from(m: &ChatMessage) -> Self {
        Self {
            role: m.role.clone(),
            content: m.content.clone(),
            name: m.name.clone(),
            tool_calls: m.tool_calls.as_ref().map(|calls| {
                calls
                    .iter()
                    .map(|c| ApiToolCall {
                        id: c.id.clone().unwrap_or_else(|| "call_0".to_string()),
                        kind: "function",
                        function: ApiFunctionCall {
                            name: c.function.name.clone(),
                            arguments: serde_json::to_string(&c.function.parameters)
                                .unwrap_or_else(|_| "{}".to_string()),
                        },
                    })
                    .collect()
            }),
            tool_call_id: m.tool_call_id.clone(),
        }
    }
}

#[derive(Serialize)]
struct ApiToolCall {
    id: String,
    #[serde(rename = "type")]
    kind: &'static str,
    function: ApiFunctionCall,
}

#[derive(Serialize)]
struct ApiFunctionCall {
    name: String,
    /// JSON-encoded arguments object (the wire format requires a string).
    arguments: String,
}

#[derive(Deserialize)]
struct ChatCompletionResponse {
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
struct Choice {
    message: ResponseMessage,
}

#[derive(Deserialize)]
struct ResponseMessage {
    content: Option<String>,
    tool_calls: Option<Vec<ResponseToolCall>>,
}

#[derive(Deserialize)]
struct ResponseToolCall {
    id: String,
    function: ResponseFunction,
}

#[derive(Deserialize)]
struct ResponseFunction {
    name: String,
    arguments: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    // Single combined test: env mutation is process-global and tests run in
    // parallel threads, so all env-touching assertions must live in one test.
    #[test]
    fn from_env_config_resolution() {
        unsafe { env::remove_var("HILTOP_LLM_BASE_URL") };
        assert!(OpenAiConfig::from_env().unwrap().is_none());

        unsafe { env::set_var("HILTOP_LLM_BASE_URL", "http://localhost:11434/v1") };
        unsafe { env::set_var("HILTOP_LLM_BASE_URL", "http://localhost:11434/v1") };
        unsafe { env::remove_var("HILTOP_LLM_MODEL") };
        assert!(OpenAiConfig::from_env().is_err());
        unsafe { env::set_var("HILTOP_LLM_MODEL", "llama3.1") };
        let config = OpenAiConfig::from_env().unwrap().unwrap();
        assert_eq!(config.base_url, "http://localhost:11434/v1");
        assert_eq!(config.model, "llama3.1");

        // Trailing slash is normalized so `format!("{base}/chat/completions")`
        // never produces a double slash.
        unsafe { env::set_var("HILTOP_LLM_BASE_URL", "http://localhost:11434/v1/") };
        let config = OpenAiConfig::from_env().unwrap().unwrap();
        assert_eq!(config.base_url, "http://localhost:11434/v1");

        unsafe { env::remove_var("HILTOP_LLM_BASE_URL") };
        unsafe { env::remove_var("HILTOP_LLM_MODEL") };
    }

    #[test]
    fn final_answer_maps_from_content() {
        let turn = to_agent_turn(ResponseMessage {
            content: Some("done".to_string()),
            tool_calls: None,
        })
        .unwrap();
        assert_eq!(
            turn,
            AgentTurn::FinalAnswer {
                text: "done".to_string()
            }
        );
    }

    #[test]
    fn tool_call_parses_arguments_string() {
        let turn = to_agent_turn(ResponseMessage {
            content: None,
            tool_calls: Some(vec![ResponseToolCall {
                id: "call_1".to_string(),
                function: ResponseFunction {
                    name: "python-sandbox".to_string(),
                    arguments: r#"{"code":"print(1)"}"#.to_string(),
                },
            }]),
        })
        .unwrap();
        match turn {
            AgentTurn::ToolCall {
                call_id,
                name,
                arguments,
            } => {
                assert_eq!(call_id, "call_1");
                assert_eq!(name, "python-sandbox");
                assert_eq!(arguments["code"], "print(1)");
            }
            other => panic!("expected ToolCall, got {other:?}"),
        }
    }

    #[test]
    fn api_key_falls_back_to_secrets_file() {
        // Same env-mutation caveat as the config test: this suite must stay
        // single-threaded about env.
        let file = std::env::temp_dir().join(format!("hiltop-key-test-{}", std::process::id()));
        std::fs::write(&file, "sk-from-file\n").unwrap();
        unsafe { env::remove_var("HILTOP_LLM_API_KEY") };
        unsafe { env::set_var("HILTOP_LLM_API_KEY_FILE", &file) };
        assert_eq!(api_key_from_env().as_deref(), Some("sk-from-file"));
        // Direct env var wins over the file.
        unsafe { env::set_var("HILTOP_LLM_API_KEY", "sk-direct") };
        assert_eq!(api_key_from_env().as_deref(), Some("sk-direct"));
        unsafe { env::remove_var("HILTOP_LLM_API_KEY") };
        unsafe { env::remove_var("HILTOP_LLM_API_KEY_FILE") };
        let _ = std::fs::remove_file(&file);
    }

    #[test]
    fn ask_human_interception_maps_to_request_human() {
        let args = serde_json::json!({"question": "Does amount include tax?"});
        let message = ResponseMessage {
            content: None,
            tool_calls: Some(vec![ResponseToolCall {
                id: "call_3".to_string(),
                function: ResponseFunction {
                    name: ASK_HUMAN_TOOL_NAME.to_string(),
                    arguments: serde_json::to_string(&args).unwrap(),
                },
            }]),
        };
        assert_eq!(
            ask_human_turn(&message),
            Some(AgentTurn::RequestHuman {
                call_id: "call_3".to_string(),
                prompt: "Does amount include tax?".to_string(),
            })
        );

        // Regular tool calls are not intercepted.
        let other = ResponseMessage {
            content: None,
            tool_calls: Some(vec![ResponseToolCall {
                id: "call_4".to_string(),
                function: ResponseFunction {
                    name: "execute_python".to_string(),
                    arguments: "{}".to_string(),
                },
            }]),
        };
        assert_eq!(ask_human_turn(&other), None);
    }

    #[test]
    fn ask_human_schema_is_valid_tool_schema() {
        let schema = ask_human_tool_schema();
        assert_eq!(schema.tool_type, "function");
        assert_eq!(schema.function.name, ASK_HUMAN_TOOL_NAME);
        assert!(schema.function.parameters.get("required").is_some());
    }

    #[test]
    fn invalid_arguments_are_an_agent_error() {
        let result = to_agent_turn(ResponseMessage {
            content: None,
            tool_calls: Some(vec![ResponseToolCall {
                id: "call_2".to_string(),
                function: ResponseFunction {
                    name: "python-sandbox".to_string(),
                    arguments: "{not json".to_string(),
                },
            }]),
        });
        assert!(result.is_err());
    }
}
