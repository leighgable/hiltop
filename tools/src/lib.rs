use core::fmt::Display;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub mod ingest;
pub mod python_code_executor;

/// One agent-callable tool.
///
/// The harness registry holds `Box<dyn Tool>` values and stays agnostic to
/// what they do; the engine only ever sees names, schemas, and results.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Name the agent uses to call this tool (function-calling name).
    fn name(&self) -> &'static str;

    /// Description + JSON input schema, advertised to the model alongside
    /// any other tools.
    fn info(&self, server_id: &str) -> ToolInfo;

    /// Execute one call. Implementations return a `ToolResult` even for bad
    /// input so the agent always gets feedback.
    async fn call(&self, arguments: &Value) -> ToolResult;
}

/// Successful tool result with a single text block.
pub fn text_result(text: impl Into<String>) -> ToolResult {
    ToolResult {
        content: vec![Content::Text {
            text: text.into(),
        }],
        is_error: Some(false),
    }
}

/// Error tool result with a single text block.
pub fn tool_error(text: impl Into<String>) -> ToolResult {
    ToolResult {
        content: vec![Content::Text {
            text: text.into(),
        }],
        is_error: Some(true),
    }
}

#[derive(Debug, Clone)]
pub struct ToolInfo {
    /// Name of the tool as reported by the MCP server
    pub name: String,
    /// Optional human-readable description of what the tool does
    pub description: Option<String>,
    /// JSON schema describing the tool's input parameters
    pub input_schema: serde_json::Value,
    /// ID of the server this tool comes from
    ///
    /// Used to route tool calls to the correct MCP server connection.
    pub server_id: String,
    /// Display name of the server for logging and debugging
    pub server_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCall {
    #[serde(rename = "type")]
    pub tool_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub function: FunctionCall,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionCall {
    pub name: String,
    pub description: Option<String>,
    pub parameters: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolResult {
    pub content: Vec<Content>,
    pub is_error: Option<bool>,
}

/// How a tool is advertised to the agent (OpenAI-style function schema).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSchema {
    #[serde(rename = "type")]
    pub tool_type: String,
    pub function: FunctionCall,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Content {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "image")]
    Image { data: String, mime_type: String },
    #[serde(rename = "resource")]
    Resource { resource: ResourceReference },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceReference {
    pub uri: String,
    pub text: Option<String>,
}

impl From<crate::ToolInfo> for ToolSchema {
    fn from(tool_info: crate::ToolInfo) -> Self {
        Self {
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: tool_info.name,
                description: tool_info.description,
                parameters: tool_info.input_schema,
            },
        }
    }
}

impl Display for ToolResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let res = self
            .content
            .iter()
            .map(|content| match content {
                Content::Text { text } => text.clone(),
                Content::Image { mime_type, .. } => {
                    format!("[Image: {mime_type}]")
                }
                Content::Resource { resource } => resource
                    .text
                    .clone()
                    .unwrap_or_else(|| format!("[Resource: {}]", resource.uri)),
            })
            .collect::<Vec<_>>()
            .join("\n");

        write!(f, "{res}")
    }
}
