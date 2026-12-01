//! The rust workspace tools as their own MCP library: check, lint,
//! and test.
//!
//! The server is bound to a validated directory and runs `cargo` in
//! it without re-checking. The ADE attaches it to a session only when
//! the directory holds a Rust project ([`is_rust_workspace`]).
//!
//! The server attaches to the fix session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use paths::Directory;
use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CancelTaskParams, ContentBlock,
    CreateTaskResult, GetTaskParams, GetTaskResult, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Task, UpdateTaskParams,
};
use rmcp::schemars::JsonSchema;
use rmcp::serde::{Deserialize, Serialize};
use rmcp::service::{MaybeSendFuture, RequestContext, RoleServer};
use rmcp::task_manager::{TaskExit, TaskManager, TaskOptions};
use rmcp::{ErrorData as McpError, Json, ServerHandler, tool, tool_router};
use std::future::Future;
use std::io::ErrorKind;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "rust-tools";

/// Whether `dir` holds a Rust project: a `Cargo.toml` or `Cargo.lock`
/// is present. The ADE uses this to decide whether to attach the rust
/// tools server to a session.
#[must_use]
pub fn is_rust_workspace(dir: &Path) -> bool {
    dir.join("Cargo.toml").is_file() || dir.join("Cargo.lock").is_file()
}

/// The rust tools server, bound to a validated directory.
#[derive(Clone)]
pub struct RustServer {
    workspace: Directory,
    /// The MCP task manager backing the cargo tools: compilation,
    /// linting, and test runs can take minutes, so clients with the
    /// tasks extension capability receive a task handle and poll
    /// `tasks/get` while the command runs.
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl RustServer {
    /// Creates the server for `workspace`.
    ///
    /// `workspace` must already be validated; the server never checks
    /// it.
    #[must_use]
    pub fn new(workspace: Directory) -> Self {
        Self {
            workspace,
            tasks: TaskManager::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Spawns a `cargo` operation as an MCP task (SEP-2663): the
    /// command runs in the background — compilation, linting, or a
    /// test run — and the client polls `tasks/get` for the result.
    fn spawn_cargo_task(
        &self,
        args: Vec<String>,
        operation: String,
        missing_dependency: Option<&'static str>,
    ) -> Task {
        let workspace = self.workspace.clone();
        let start_message = format!("running {operation}");
        self.tasks.spawn(
            TaskOptions::new().with_status_message(start_message),
            move |ctx| {
                Box::pin(async move {
                    tokio::select! {
                        _ = ctx.cancelled() => Err(TaskExit::Cancelled),
                        result = run_cargo(
                            workspace.as_path(),
                            &args,
                            &operation,
                            missing_dependency,
                        ) => {
                            ctx.set_status_message(if result.is_ok() {
                                format!("{operation} succeeded")
                            } else {
                                format!("{operation} failed")
                            });
                            result.map(to_call_result).map_err(TaskExit::from)
                        }
                    }
                })
            },
        )
    }
}

/// Serves the rust tools over Streamable HTTP on an ephemeral loopback
/// port, bound to `workspace`.
pub async fn serve(workspace: Directory) -> anyhow::Result<RunningServer> {
    http::serve(RustServer::new(workspace)).await
}

/// The tools' wire types.
///
/// The schemars `JsonSchema` derives build their schemas through
/// `serde_json::json`; that is generated code, not the hand-written
/// payloads the macro ban targets.
#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod wire {
    use super::*;

    #[derive(Default, Deserialize, JsonSchema)]
    pub(crate) struct RustToolParams {}

    #[derive(Serialize, JsonSchema)]
    pub(crate) struct RustToolResult {
        pub(crate) status: i32,
        pub(crate) stdout: String,
        pub(crate) stderr: String,
    }
}
use wire::{RustToolParams, RustToolResult};

#[derive(Serialize)]
struct RustToolError {
    error: String,
    reason: String,
}

impl RustToolError {
    fn into_json_value(self) -> Option<serde_json::Value> {
        serde_json::to_value(self).ok()
    }
}

#[tool_router]
impl RustServer {
    #[tool(
        description = "Check the whole Rust workspace, including test targets. Clients that declare the tasks extension capability receive a task handle while the command runs in the background",
        annotations(
            title = "Rust Check",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_check(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(
            self.workspace.as_path(),
            &[
                "check".to_owned(),
                "--quiet".to_owned(),
                "--all-targets".to_owned(),
            ],
            "cargo check",
            None,
        )
        .await
    }

    #[tool(
        description = "Run Clippy and report style/correctness issues. Clients that declare the tasks extension capability receive a task handle while the command runs in the background",
        annotations(
            title = "Rust Lint",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_lint(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(
            self.workspace.as_path(),
            &["clippy".to_owned()],
            "cargo clippy",
            None,
        )
        .await
    }

    #[tool(
        description = "Run the full Rust test suite. Clients that declare the tasks extension capability receive a task handle while the tests run in the background",
        annotations(
            title = "Rust Test",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_test(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(
            self.workspace.as_path(),
            &[
                "nextest".to_owned(),
                "run".to_owned(),
                "--cargo-quiet".to_owned(),
            ],
            "cargo nextest",
            Some("cargo-nextest"),
        )
        .await
    }
}

/// The cargo operation a tool name names, as its arguments, its
/// operation label, and the missing-dependency hint a failed spawn
/// reports.
fn cargo_operation(tool: &str) -> Option<(Vec<String>, &'static str, Option<&'static str>)> {
    let args = |values: &[&str]| values.iter().map(ToString::to_string).collect();
    match tool {
        "rust_check" => Some((
            args(&["check", "--quiet", "--all-targets"]),
            "cargo check",
            None,
        )),
        "rust_lint" => Some((args(&["clippy"]), "cargo clippy", None)),
        "rust_test" => Some((
            args(&["nextest", "run", "--cargo-quiet"]),
            "cargo nextest",
            Some("cargo-nextest"),
        )),
        _ => None,
    }
}

/// The typed result's model-facing shape: the payload as JSON text.
fn to_call_result(result: Json<RustToolResult>) -> CallToolResult {
    let payload = serde_json::to_string(&result.0).unwrap_or_default();
    CallToolResult::success(vec![ContentBlock::text(payload)])
}

impl ServerHandler for RustServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new("kid-agentic-coding-rust", env!("CARGO_PKG_VERSION"))
                .with_title("Rust Tools"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // SEP-2663: the server decides per-request whether to
        // materialize a task, but MUST NOT return one unless the
        // request declared the tasks extension capability. The cargo
        // operations — compilation, linting, tests — can take a
        // while, so clients with task support get a task handle and
        // poll `tasks/get`.
        let client_supports_tasks = context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks());
        if client_supports_tasks
            && let Some((args, operation, missing_dependency)) =
                cargo_operation(request.name.as_ref())
        {
            let task = self.spawn_cargo_task(args, operation.to_owned(), missing_dependency);
            return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
        }

        let tool_call_context =
            rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        self.tool_router.call(tool_call_context).await
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(self.tool_router.list_all()))
    }

    fn get_task(
        &self,
        request: GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<GetTaskResult, McpError>> + MaybeSendFuture + '_ {
        let result = self.tasks.get_task(&request.task_id);
        std::future::ready(result.map(GetTaskResult::new))
    }

    fn update_task(
        &self,
        request: UpdateTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<(), McpError>> + MaybeSendFuture + '_ {
        std::future::ready(
            self.tasks
                .update_task(&request.task_id, request.input_responses),
        )
    }

    fn cancel_task(
        &self,
        request: CancelTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<(), McpError>> + MaybeSendFuture + '_ {
        std::future::ready(self.tasks.cancel_task(&request.task_id))
    }
}

async fn run_cargo(
    workspace: &Path,
    args: &[String],
    operation: &str,
    missing_dependency: Option<&'static str>,
) -> Result<Json<RustToolResult>, McpError> {
    // `kill_on_drop` ties the child's life to the await: a cancelled
    // task drops the future, and the dropped child takes the running
    // cargo command with it, instead of leaving an orphaned build
    // behind.
    let child = Command::new("cargo")
        .args(args)
        .current_dir(workspace)
        .stdin(Stdio::null())
        // Unlike std's `output()`, tokio's `wait_with_output` captures
        // only what is piped: without these, stdout and stderr leak to
        // the server process and the result carries nothing.
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| {
            tracing::error!(?err, operation, "cargo failed to execute");
            let reason = if err.kind() == ErrorKind::NotFound {
                missing_dependency.map_or_else(
                    || err.to_string(),
                    |dependency| format!("{dependency} is not installed"),
                )
            } else {
                err.to_string()
            };
            McpError::internal_error(
                format!("failed to execute {operation}"),
                RustToolError {
                    error: format!("failed to execute {operation}"),
                    reason,
                }
                .into_json_value(),
            )
        })?;
    let output = child.wait_with_output().await.map_err(|err| {
        tracing::error!(?err, operation, "cargo task failed");
        McpError::internal_error(
            format!("failed to run {operation}"),
            RustToolError {
                error: format!("failed to run {operation}"),
                reason: err.to_string(),
            }
            .into_json_value(),
        )
    })?;

    let status = output.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    Ok(Json(RustToolResult {
        status,
        stdout: stdout.into_owned(),
        stderr: stderr.into_owned(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{env, fs, path::PathBuf, process};

    #[tokio::test]
    async fn a_cargo_task_completes_and_polls_to_result() {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-rust-tools-task-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        let server =
            RustServer::new(Directory::new(directory).expect("the temp directory is a directory"));

        // `cargo --version` runs fast but takes the task path: the
        // handle comes back immediately, the result through polling.
        let task = server.spawn_cargo_task(
            vec!["--version".to_owned()],
            "cargo --version".to_owned(),
            Some("cargo"),
        );

        let mut detailed = None;
        for _ in 0..100 {
            let state = server
                .tasks
                .get_task(&task.task_id)
                .expect("the task exists");
            if state.status().is_terminal() {
                detailed = Some(state);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            rmcp::model::TaskStatus::Completed,
            detailed
                .expect("the task did not reach a terminal state")
                .status()
        );
    }

    #[test]
    fn every_tool_names_a_cargo_operation() {
        for tool in ["rust_check", "rust_lint", "rust_test"] {
            assert!(
                cargo_operation(tool).is_some(),
                "{tool} runs as a cargo task"
            );
        }
        assert!(cargo_operation("unknown").is_none());
    }

    #[test]
    fn is_rust_workspace_detects_a_cargo_manifest() {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-rust-tools-ws-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        assert!(!is_rust_workspace(&directory));

        fs::write(directory.join("Cargo.toml"), "[package]\n").expect("write manifest");
        assert!(is_rust_workspace(&directory));

        fs::remove_file(directory.join("Cargo.toml")).expect("remove manifest");
        fs::write(directory.join("Cargo.lock"), "").expect("write lock file");
        assert!(is_rust_workspace(&directory));

        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn is_rust_workspace_is_false_for_a_missing_directory() {
        let missing: PathBuf = env::temp_dir().join(format!(
            "kid-agentic-coding-rust-tools-missing-{}",
            process::id()
        ));
        assert!(!is_rust_workspace(&missing));
    }
}
