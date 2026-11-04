//! Rust host side of the `sandbox/executor.py` persistent Python subprocess.
//!
//! The embedded script is launched once as `python3 -u -c <script> <work_dir>`
//! and speaks line-delimited JSON over stdin/stdout:
//!
//! ```text
//! -> {"type": "execute", "code": "...", "outputs": [{"name": "plot.png"}]}
//! <- {"stdout": "...", "stderr": "...", "exception": null,
//!     "last_expr_repr": "...", "last_expr_type": "...",
//!     "images": [...], "video_frames": [...], "files": [...],
//!     "execution_time_ms": 123}
//!
//! -> {"type": "reset"}     -> {"success": true}
//! -> {"type": "shutdown"}  (process exits)
//! ```
//!
//! The namespace persists across `execute` calls (Jupyter-style), so the
//! agent can define variables in one call and use them in the next.

use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Content, FunctionCall, Tool, ToolInfo, ToolResult, tool_error};

/// The embedded sandbox script (kept in sync with `tools/sandbox/executor.py`).
const EXECUTOR_SCRIPT: &str = include_str!("../sandbox/executor.py");

/// Name the agent uses to call this tool.
pub const TOOL_NAME: &str = "execute_python";

// ---------------------------------------------------------------------------
// Request/response types (mirroring the JSON protocol of executor.py)
// ---------------------------------------------------------------------------

/// A file the agent asks the sandbox to hand back after execution.
#[derive(Debug, Clone, Serialize)]
pub struct DeclaredOutput {
    /// File name, relative to the sandbox working directory.
    pub name: String,
    /// Optional format hint ("csv", "png", ...). Inferred from the file
    /// extension when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
}

impl DeclaredOutput {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            format: None,
        }
    }

    pub fn with_format(name: impl Into<String>, format: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            format: Some(format.into()),
        }
    }
}

/// A captured image (matplotlib figure, PIL image, or animation frame).
#[derive(Debug, Clone, Deserialize)]
pub struct CapturedMedia {
    pub format: String,
    pub data_base64: String,
}

/// One declared output file as returned by the sandbox.
#[derive(Debug, Clone, Deserialize)]
pub struct ExecuteFile {
    pub name: Option<String>,
    pub format: Option<String>,
    pub mime_type: Option<String>,
    pub size_bytes: Option<u64>,
    pub text: Option<String>,
    pub data_base64: Option<String>,
    pub error: Option<String>,
}

/// Result of one `execute` call.
#[derive(Debug, Clone, Deserialize)]
pub struct ExecutionResult {
    pub stdout: String,
    pub stderr: String,
    #[serde(default)]
    pub exception: Option<String>,
    #[serde(default)]
    pub last_expr_repr: Option<String>,
    #[serde(default)]
    pub last_expr_type: Option<String>,
    #[serde(default)]
    pub images: Vec<CapturedMedia>,
    #[serde(default)]
    pub video_frames: Vec<CapturedMedia>,
    #[serde(default)]
    pub files: Vec<ExecuteFile>,
    pub execution_time_ms: u64,
}

impl ExecutionResult {
    /// True when the sandbox reported a Python-level exception.
    pub fn is_error(&self) -> bool {
        self.exception.is_some()
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub enum ExecutorError {
    /// Failed to spawn the python subprocess (or create the work dir).
    Spawn(std::io::Error),
    /// IPC over stdin/stdout failed.
    Io(std::io::Error),
    /// A protocol message failed to (de)serialize.
    Json(serde_json::Error),
    /// The sandbox violated the protocol (e.g. exited mid-conversation).
    Protocol(String),
}

impl fmt::Display for ExecutorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecutorError::Spawn(e) => write!(f, "failed to spawn python sandbox: {e}"),
            ExecutorError::Io(e) => write!(f, "sandbox IPC failed: {e}"),
            ExecutorError::Json(e) => write!(f, "sandbox protocol JSON error: {e}"),
            ExecutorError::Protocol(msg) => write!(f, "sandbox protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ExecutorError {}

// ---------------------------------------------------------------------------
// PythonExecutor: owns the persistent subprocess
// ---------------------------------------------------------------------------

/// A persistent Python sandbox process.
///
/// Variables defined by executed code survive across `execute` calls until
/// `reset` is called or the process is dropped.
pub struct PythonExecutor {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    work_dir: PathBuf,
}

impl PythonExecutor {
    /// Spawn a sandbox using `python3` from `PATH`, with `work_dir` as the
    /// working directory (created if missing).
    pub fn spawn(work_dir: impl AsRef<Path>) -> Result<Self, ExecutorError> {
        Self::spawn_with_python("python3", work_dir)
    }

    /// Spawn a sandbox with an explicit python interpreter.
    pub fn spawn_with_python(
        python: &str,
        work_dir: impl AsRef<Path>,
    ) -> Result<Self, ExecutorError> {
        let work_dir = work_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&work_dir).map_err(ExecutorError::Spawn)?;

        let mut child = Command::new(python)
            .arg("-u") // unbuffered I/O, required by the protocol
            .arg("-c")
            .arg(EXECUTOR_SCRIPT)
            .arg(&work_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // Startup errors (missing deps, bad interpreter) go to the host's
            // stderr instead of silently corrupting the protocol stream.
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(ExecutorError::Spawn)?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| ExecutorError::Protocol("failed to open sandbox stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ExecutorError::Protocol("failed to open sandbox stdout".into()))?;

        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            work_dir,
        })
    }

    /// The sandbox working directory.
    pub fn work_dir(&self) -> &Path {
        &self.work_dir
    }

    /// Execute `code`, returning stdout/stderr, the repr of the last
    /// expression, any captured figures, and the declared output files.
    pub fn execute(&mut self, code: &str) -> Result<ExecutionResult, ExecutorError> {
        self.execute_with_outputs(code, None::<&[DeclaredOutput]>)
    }

    /// Like [`execute`](Self::execute), but also asks the sandbox to read
    /// back the given output files from the working directory.
    pub fn execute_with_outputs(
        &mut self,
        code: &str,
        outputs: Option<&[DeclaredOutput]>,
    ) -> Result<ExecutionResult, ExecutorError> {
        let req = json!({
            "type": "execute",
            "code": code,
            "outputs": outputs.unwrap_or(&[]),
        });
        self.send(&req)?;
        let resp = self.recv()?;
        serde_json::from_value(resp).map_err(ExecutorError::Json)
    }

    /// Clear the persistent namespace (as if the sandbox were fresh).
    pub fn reset(&mut self) -> Result<(), ExecutorError> {
        self.send(&json!({ "type": "reset" }))?;
        let resp = self.recv()?;
        match resp.get("success").and_then(Value::as_bool) {
            Some(true) => Ok(()),
            _ => Err(ExecutorError::Protocol(format!(
                "unexpected reset response: {resp}"
            ))),
        }
    }

    /// Ask the sandbox to exit and wait for it.
    pub fn shutdown(mut self) -> Result<(), ExecutorError> {
        let _ = self.send(&json!({ "type": "shutdown" }));
        self.child
            .wait()
            .map_err(ExecutorError::Io)
            .map(|_| ())
    }

    fn send(&mut self, msg: &Value) -> Result<(), ExecutorError> {
        let mut line = serde_json::to_vec(msg).map_err(ExecutorError::Json)?;
        line.push(b'\n');
        self.stdin.write_all(&line).map_err(ExecutorError::Io)?;
        self.stdin.flush().map_err(ExecutorError::Io)
    }

    fn recv(&mut self) -> Result<Value, ExecutorError> {
        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).map_err(ExecutorError::Io)?;
        if n == 0 {
            return Err(ExecutorError::Protocol(
                "sandbox closed its stdout without responding".into(),
            ));
        }
        serde_json::from_str(line.trim()).map_err(ExecutorError::Json)
    }
}

impl Drop for PythonExecutor {
    fn drop(&mut self) {
        // Don't wait() (that could block on user code); just kill it.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// ---------------------------------------------------------------------------
// One-shot convenience
// ---------------------------------------------------------------------------

/// Spawn a throwaway sandbox in a fresh temp directory, run `code`, and shut
/// the sandbox down. Good for stateless tool calls.
pub fn run_python_sandbox(code: &str) -> ToolResult {
    let work_dir = std::env::temp_dir().join(format!("hiltop-sandbox-{}", std::process::id()));
    match PythonExecutor::spawn(&work_dir).and_then(|mut ex| {
        let result = ex.execute(code)?;
        ex.shutdown()?;
        Ok(result)
    }) {
        Ok(result) => execution_result_to_tool_result(&result),
        Err(e) => ToolResult {
            content: vec![Content::Text { text: e.to_string() }],
            is_error: Some(true),
        },
    }
}

// ---------------------------------------------------------------------------
// Tool integration (agent-facing)
// ---------------------------------------------------------------------------

/// Tool description + JSON schema, suitable for advertising to the agent
/// alongside MCP tools.
pub fn python_tool_info(server_id: impl Into<String>) -> ToolInfo {
    ToolInfo {
        name: TOOL_NAME.to_string(),
        description: Some(
            "Execute Python code in a persistent sandbox. Variables persist \
             across calls. The repr of the last expression, stdout/stderr, \
             matplotlib figures, PIL images, and declared output files are \
             returned."
                .to_string(),
        ),
        input_schema: json!({
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "Python code to execute."
                },
                "outputs": {
                    "type": "array",
                    "description": "Optional files to read back from the sandbox working directory.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": { "type": "string" },
                            "format": { "type": "string" }
                        },
                        "required": ["name"]
                    }
                }
            },
            "required": ["code"]
        }),
        server_id: server_id.into(),
        server_name: "python-sandbox".to_string(),
    }
}

/// Handle one agent tool call: parse `{"code": ..., "outputs": [...]}` and
/// run it against the persistent sandbox.
pub fn handle_tool_call(
    executor: &mut PythonExecutor,
    call: &FunctionCall,
) -> ToolResult {
    let params = &call.parameters;

    let Some(code) = params.get("code").and_then(Value::as_str) else {
        return ToolResult {
            content: vec![Content::Text {
                text: "missing required parameter `code` (string)".to_string(),
            }],
            is_error: Some(true),
        };
    };

    let outputs: Vec<DeclaredOutput> = params
        .get("outputs")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let name = item.get("name")?.as_str()?.to_string();
                    let format = item.get("format").and_then(Value::as_str).map(String::from);
                    Some(DeclaredOutput { name, format })
                })
                .collect()
        })
        .unwrap_or_default();

    match executor.execute_with_outputs(code, Some(&outputs)) {
        Ok(result) => execution_result_to_tool_result(&result),
        Err(e) => ToolResult {
            content: vec![Content::Text { text: e.to_string() }],
            is_error: Some(true),
        },
    }
}

/// [`Tool`] adapter around the persistent sandbox so the registry can treat
/// it uniformly with every other tool.
pub struct PythonTool {
    executor: Arc<Mutex<PythonExecutor>>,
}

impl PythonTool {
    pub fn new(executor: PythonExecutor) -> Self {
        Self {
            executor: Arc::new(Mutex::new(executor)),
        }
    }
}

#[async_trait]
impl Tool for PythonTool {
    fn name(&self) -> &'static str {
        TOOL_NAME
    }

    fn info(&self, server_id: &str) -> ToolInfo {
        python_tool_info(server_id)
    }

    async fn call(&self, arguments: &Value) -> ToolResult {
        let executor = self.executor.clone();
        let call = FunctionCall {
            name: TOOL_NAME.to_string(),
            description: None,
            parameters: arguments.clone(),
        };
        // The subprocess round-trip is blocking I/O; keep it off the executor.
        match tokio::task::spawn_blocking(move || match executor.lock() {
            Ok(mut executor) => handle_tool_call(&mut executor, &call),
            Err(_) => tool_error("python sandbox lock poisoned"),
        })
        .await
        {
            Ok(result) => result,
            Err(e) => tool_error(format!("python sandbox task failed to complete: {e}")),
        }
    }
}

/// Convert a sandbox response into the agent-facing [`ToolResult`]:
/// a text summary plus any captured images as image content blocks.
pub fn execution_result_to_tool_result(result: &ExecutionResult) -> ToolResult {
    let mut text = String::new();

    if !result.stdout.is_empty() {
        text.push_str(&format!("stdout:\n{}\n", result.stdout));
    }
    if !result.stderr.is_empty() {
        text.push_str(&format!("stderr:\n{}\n", result.stderr));
    }
    if let Some(exc) = &result.exception {
        text.push_str(&format!("exception:\n{exc}\n"));
    }
    match (&result.last_expr_repr, &result.last_expr_type) {
        (Some(repr), Some(ty)) => text.push_str(&format!("result ({ty}):\n{repr}\n")),
        (Some(repr), None) => text.push_str(&format!("result:\n{repr}\n")),
        _ => {}
    }
    for file in &result.files {
        match (&file.error, &file.text) {
            (Some(err), _) => text.push_str(&format!(
                "file `{}`: error: {err}\n",
                file.name.as_deref().unwrap_or("?")
            )),
            (None, Some(content)) => {
                text.push_str(&format!("file `{}`:\n{content}\n", file.name.as_deref().unwrap_or("?")))
            }
            (None, None) => text.push_str(&format!(
                "file `{}`: {} bytes ({}) received as base64\n",
                file.name.as_deref().unwrap_or("?"),
                file.size_bytes.unwrap_or(0),
                file.mime_type.as_deref().unwrap_or("application/octet-stream"),
            )),
        }
    }
    if result.video_frames.is_empty() {
        text.push_str(&format!("execution_time_ms: {}\n", result.execution_time_ms));
    } else {
        text.push_str(&format!(
            "execution_time_ms: {} ({} animation frame(s) captured)\n",
            result.execution_time_ms,
            result.video_frames.len()
        ));
    }
    if text.is_empty() {
        text = "(no output)".to_string();
    }

    let mut content = vec![Content::Text { text }];
    for media in result.images.iter().chain(result.video_frames.iter()) {
        content.push(Content::Image {
            data: media.data_base64.clone(),
            mime_type: mime_for_format(&media.format),
        });
    }

    ToolResult {
        content,
        is_error: Some(result.is_error()),
    }
}

fn mime_for_format(format: &str) -> String {
    match format {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        other => return format!("image/{other}"),
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_namespace_and_last_expr() {
        let dir = std::env::temp_dir().join(format!(
            "hiltop-test-{}-persistent",
            std::process::id()
        ));
        let mut ex = PythonExecutor::spawn(&dir).expect("spawn sandbox");

        let r1 = ex.execute("x = 21").unwrap();
        assert!(!r1.is_error(), "{}", r1.exception.unwrap_or_default());

        let r2 = ex.execute("x * 2").unwrap();
        assert_eq!(r2.last_expr_repr.as_deref(), Some("42"));

        ex.reset().unwrap();
        let r3 = ex.execute("'x' in dir()").unwrap();
        assert_eq!(r3.last_expr_repr.as_deref(), Some("False"));

        ex.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exceptions_are_reported_not_fatal() {
        let dir = std::env::temp_dir().join(format!(
            "hiltop-test-{}-exception",
            std::process::id()
        ));
        let mut ex = PythonExecutor::spawn(&dir).unwrap();

        let r = ex.execute("1 / 0").unwrap();
        assert!(r.is_error());
        assert!(r.exception.unwrap().contains("ZeroDivisionError"));

        // Sandbox is still alive afterwards.
        let r2 = ex.execute("'still alive'").unwrap();
        assert_eq!(r2.last_expr_repr.as_deref(), Some("'still alive'"));

        ex.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stdout_capture_and_declared_outputs() {
        let dir = std::env::temp_dir().join(format!(
            "hiltop-test-{}-outputs",
            std::process::id()
        ));
        let mut ex = PythonExecutor::spawn(&dir).unwrap();

        let code = r#"
with open("result.csv", "w") as f:
    f.write("a,b\n1,2\n")
print("done")
"#;
        let r = ex
            .execute_with_outputs(code, Some(&[DeclaredOutput::new("result.csv")]))
            .unwrap();
        assert_eq!(r.stdout.trim(), "done");
        assert_eq!(r.files.len(), 1);
        let f = &r.files[0];
        assert_eq!(f.name.as_deref(), Some("result.csv"));
        assert_eq!(f.text.as_deref(), Some("a,b\n1,2\n"));

        ex.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
