//! Demo CLI for the Python sandbox tool: spawns a sandbox, runs a snippet,
//! and prints the ToolResult the agent would see.

use tools::python_code_executor::{PythonExecutor, execution_result_to_tool_result};

fn main() {
    let work_dir = std::env::temp_dir().join("hiltop-python-demo");
    let mut executor = PythonExecutor::spawn(&work_dir).expect("spawn python sandbox");

    let result = executor
        .execute(
            r#"
import math
radius = 2
print("computing area...")
area = math.pi * radius ** 2
area
"#,
        )
        .expect("execute code");

    let tool_result = execution_result_to_tool_result(&result);
    println!("is_error: {:?}", tool_result.is_error);
    println!("---");
    println!("{tool_result}");

    executor.shutdown().expect("shutdown sandbox");
}
