//! Integration layer between the agent harness and the `tools` crate.
//!
//! [`ToolRegistry`] dispatches agent tool calls by name over a uniform
//! `Box<dyn Tool>` list, so the engine and state machine stay agnostic to
//! what tools exist. Built-in tools (Python sandbox, ingestion) are added at
//! startup; MCP servers can later be folded into the same list.

use std::path::Path;

use serde_json::Value;
use tools::Tool;
use tools::python_code_executor::{ExecutorError, PythonExecutor, PythonTool};

pub use tools::ingest;
pub use tools::python_code_executor;

/// Registry of everything the agent may call. Order of `tool_infos()` is
/// the order tools are advertised to the model.
#[derive(Clone)]
pub struct ToolRegistry {
    tools: Vec<std::sync::Arc<dyn Tool>>,
}

impl ToolRegistry {
    /// Registry with no tools configured.
    pub fn new() -> Self {
        Self { tools: Vec::new() }
    }

    /// Registry backed by a persistent Python sandbox in `work_dir`, using
    /// `python3` from `PATH`.
    pub fn with_python(work_dir: impl AsRef<Path>) -> Result<Self, ExecutorError> {
        Ok(Self {
            tools: vec![std::sync::Arc::new(PythonTool::new(PythonExecutor::spawn(
                work_dir,
            )?))],
        })
    }

    /// Registry backed by a persistent Python sandbox using an explicit
    /// interpreter path (e.g. a nix store venv: `HILTOP_PYTHON`).
    pub fn with_python_at(
        work_dir: impl AsRef<Path>,
        python: &str,
    ) -> Result<Self, ExecutorError> {
        Ok(Self {
            tools: vec![std::sync::Arc::new(PythonTool::new(
                PythonExecutor::spawn_with_python(python, work_dir)?,
            ))],
        })
    }

    /// Add a tool (e.g. the ingestion sink, or an MCP-backed tool later).
    pub fn add_tool(&mut self, tool: std::sync::Arc<dyn Tool>) {
        self.tools.push(tool);
    }

    /// Tools to advertise to the agent (sent to the model as function
    /// schemas).
    pub fn tool_infos(&self) -> Vec<tools::ToolInfo> {
        self.tools.iter().map(|t| t.info("hiltop")).collect()
    }

    /// Run one tool call. Returns a `ToolResult` even for unknown tools so
    /// the agent always gets feedback.
    pub async fn dispatch(&self, name: &str, arguments: &Value) -> tools::ToolResult {
        for tool in &self.tools {
            if tool.name() == name {
                return tool.call(arguments).await;
            }
        }
        tools::tool_error(format!("unknown tool: {name}"))
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}
