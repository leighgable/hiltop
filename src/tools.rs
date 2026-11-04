//! Integration layer between the agent harness and the `tools` sandbox crate.
//!
//! [`ToolRegistry`] dispatches agent tool calls by name: built-in tools (the
//! Python sandbox) run in-process via a persistent executor; everything else
//! is an error until MCP servers are wired in.

use std::path::Path;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tools::python_code_executor::{
    ExecutorError, PythonExecutor, TOOL_NAME, handle_tool_call, python_tool_info,
};
use tools::{Content, FunctionCall, ToolInfo, ToolResult};

pub use tools::python_code_executor;

#[derive(Clone)]
pub struct ToolRegistry {
    python: Option<Arc<Mutex<PythonExecutor>>>,
}

impl ToolRegistry {
    /// Registry with no built-in tools configured.
    pub fn new() -> Self {
        Self { python: None }
    }

    /// Registry backed by a persistent Python sandbox in `work_dir`, using
    /// `python3` from `PATH`.
    pub fn with_python(work_dir: impl AsRef<Path>) -> Result<Self, ExecutorError> {
        Ok(Self {
            python: Some(Arc::new(Mutex::new(PythonExecutor::spawn(work_dir)?))),
        })
    }

    /// Registry backed by a persistent Python sandbox using an explicit
    /// interpreter path (e.g. a nix store venv: `HILTOP_PYTHON`).
    pub fn with_python_at(
        work_dir: impl AsRef<Path>,
        python: &str,
    ) -> Result<Self, ExecutorError> {
        Ok(Self {
            python: Some(Arc::new(Mutex::new(PythonExecutor::spawn_with_python(
                python, work_dir,
            )?))),
        })
    }

    /// Tools to advertise to the agent (e.g. appended to the system prompt or
    /// sent to the model as function schemas).
    pub fn tool_infos(&self) -> Vec<ToolInfo> {
        let mut infos = Vec::new();
        if self.python.is_some() {
            infos.push(python_tool_info("python-sandbox"));
        }
        infos
    }

    /// Run one tool call. Returns a `ToolResult` even for unknown tools so the
    /// agent always gets feedback.
    pub async fn dispatch(&self, name: &str, arguments: &Value) -> ToolResult {
        match name {
            TOOL_NAME => self.dispatch_python(name, arguments).await,
            other => ToolResult {
                content: vec![Content::Text {
                    text: format!("unknown tool: {other}"),
                }],
                is_error: Some(true),
            },
        }
    }

    async fn dispatch_python(&self, name: &str, arguments: &Value) -> ToolResult {
        let Some(python) = self.python.clone() else {
            return ToolResult {
                content: vec![Content::Text {
                    text: "python sandbox is not configured".to_string(),
                }],
                is_error: Some(true),
            };
        };

        let call = FunctionCall {
            name: name.to_string(),
            description: None,
            parameters: arguments.clone(),
        };

        // The subprocess round-trip is blocking I/O; keep it off the executor.
        match tokio::task::spawn_blocking(move || match python.lock() {
            Ok(mut executor) => handle_tool_call(&mut executor, &call),
            Err(_) => ToolResult {
                content: vec![Content::Text {
                    text: "python sandbox lock poisoned".to_string(),
                }],
                is_error: Some(true),
            },
        })
        .await
        {
            Ok(result) => result,
            Err(e) => ToolResult {
                content: vec![Content::Text {
                    text: format!("python sandbox task failed to complete: {e}"),
                }],
                is_error: Some(true),
            },
        }
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}
