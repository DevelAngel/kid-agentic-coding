//! The git workspace tools as their own MCP library: status, diff,
//! add, commit, and the commit-fix abort.
//!
//! The server is bound to the directory the caller validated: the
//! tools run `git` in that directory without re-checking it. A
//! `git_commit` success is the
//! commit-fix workflow's completion fact, and a `commit_fix_abort` call
//! is its abort fact, so the server reports every git tool's outcome
//! over the [`tokio::sync::mpsc`] channel the
//! caller supplies — the runner observes it in-process, by wire name,
//! without depending on the agent's ACP tool announcements.
//!
//! The server attaches to the fix session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives in this module build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod commit;
mod http;

pub use commit::{CommitMessageError, CommitParams, CommitType, build_commit_message};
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
use rmcp::serde::Deserialize;
use rmcp::service::{MaybeSendFuture, RequestContext, RoleServer};
use rmcp::task_manager::{TaskExit, TaskManager, TaskOptions};
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_router};
use serde::Serialize;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::process::Command;
use tokio::sync::mpsc;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "git-commit-fix-close-tools";

/// The tool whose success completes the commit-fix workflow.
pub const COMMIT_TOOL: &str = "git_commit";

/// The tool by which the fix agent aborts the commit-fix workflow.
pub const ABORT_TOOL: &str = "commit_fix_abort";

/// A finished git tool, reported to the workflow runner.
///
/// A successful [`COMMIT_TOOL`] call is the commit-fix workflow's
/// completion fact; an [`ABORT_TOOL`] call is its abort fact, with the
/// agent's reason in `abort_reason`.
#[derive(Debug)]
pub struct ToolFinished {
    /// The repository the tool ran in: the server's bound workspace,
    /// by which the runner routes the fact to the fix that owns it.
    pub repo: Directory,
    /// The MCP tool name, e.g. `git_commit`.
    pub tool: ToolName,
    /// Whether the tool call succeeded.
    pub success: bool,
    /// Why the agent aborted the workflow, for [`ABORT_TOOL`] calls.
    pub abort_reason: Option<String>,
}

/// The name of an MCP tool, e.g. `git_commit`.
///
/// A distinct type so a tool name cannot be confused with a server
/// name, a URL, or a reason string in the runner's channel plumbing.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ToolName(String);

impl ToolName {
    /// Wraps a tool name. Call sites pass the crate's tool constants.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// The tool name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The git tools server, bound to a validated directory.
#[derive(Clone)]
pub struct GitServer {
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
    /// The MCP task manager backing the `git_commit` task: pre-commit
    /// hooks can run for minutes, so clients with the tasks extension
    /// capability receive a task handle and poll `tasks/get` while the
    /// hooks run.
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GitServer {
    /// Creates the server for `workspace`, reporting tool outcomes to `events`.
    ///
    /// `workspace` must already be validated; the server never checks
    /// it.
    #[must_use]
    pub fn new(events: mpsc::Sender<ToolFinished>, workspace: Directory) -> Self {
        Self {
            events,
            workspace,
            tasks: TaskManager::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Spawns the commit as an MCP task (SEP-2663): the command runs
    /// in the background — pre-commit hooks included — and the
    /// completion fact is reported when the command ends, not when the
    /// call is accepted. The client polls `tasks/get` for the result.
    fn spawn_commit_task(&self, message: String, amend: bool) -> Task {
        let workspace = self.workspace.clone();
        let events = self.events.clone();
        self.tasks.spawn(
            TaskOptions::new().with_status_message("running git commit".to_owned()),
            move |ctx| {
                Box::pin(async move {
                    tokio::select! {
                        _ = ctx.cancelled() => Err(TaskExit::Cancelled),
                        result = commit_once(workspace, events, &message, amend) => {
                            ctx.set_status_message(if result.is_ok() {
                                "git commit succeeded".to_owned()
                            } else {
                                "git commit failed".to_owned()
                            });
                            result.map_err(TaskExit::from)
                        }
                    }
                })
            },
        )
    }
}

/// Serves the git tools over Streamable HTTP on an ephemeral loopback
/// port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(GitServer::new(events, workspace)).await
}

/// The tools' wire parameter types.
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

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct AddParams {
        /// File or directory path, relative to the workspace root.
        pub(crate) path: PathBuf,
    }

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct AbortParams {
        /// Why the fix workflow is aborted: the error the committing
        /// agent reports back to the caller.
        pub(crate) reason: AbortReason,
    }

    /// Why the fix workflow was aborted: a trimmed, non-empty string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub struct AbortReason(String);

    impl AbortReason {
        /// Creates the reason from a non-empty, non-blank string.
        pub fn new(value: &str) -> Result<Self, AbortReasonError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(AbortReasonError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The reason text.
        #[must_use]
        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for AbortReason {
        type Error = AbortReasonError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not an [`AbortReason`].
    #[derive(Debug, thiserror::Error)]
    #[error("`reason` must be a non-empty string")]
    pub struct AbortReasonError;
}
use wire::{AbortParams, AddParams};

#[tool_router]
impl GitServer {
    #[tool(
        description = "Aborts the commit-fix workflow with an error. Call this only when the commit cannot be made - for example the changes are uncommittable, the requested change turns out to be wrong, or the repository state makes the fix impossible. The reason is reported to the caller as the workflow's failure.",
        annotations(
            title = "Abort Commit Fix",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn commit_fix_abort(
        &self,
        Parameters(params): Parameters<AbortParams>,
    ) -> Result<CallToolResult, McpError> {
        self.report_abort(params.reason.as_str()).await;
        Ok(CallToolResult::success(vec![ContentBlock::text(
            "commit-fix workflow aborted: the caller receives the reason as the error",
        )]))
    }

    #[tool(
        description = "Shows the current Git status",
        annotations(
            title = "Git Status",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn git_status(&self) -> Result<CallToolResult, McpError> {
        let result = command_result(
            self.workspace.as_path(),
            "git",
            &["status", "--short"],
            "git status",
        )
        .await;
        self.report(ToolName::new("git_status"), result.is_ok())
            .await;
        result
    }

    #[tool(
        description = "Shows the current Git diff",
        annotations(
            title = "Git Diff",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn git_diff(&self) -> Result<CallToolResult, McpError> {
        let result = command_result(self.workspace.as_path(), "git", &["diff"], "git diff").await;
        self.report(ToolName::new("git_diff"), result.is_ok()).await;
        result
    }

    #[tool(
        description = "Stages a file or directory with Git",
        annotations(
            title = "Git Add",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn git_add(
        &self,
        Parameters(params): Parameters<AddParams>,
    ) -> Result<CallToolResult, McpError> {
        let path = params.path.to_string_lossy();
        let result = command_result(
            self.workspace.as_path(),
            "git",
            &["add", path.as_ref()],
            "git add",
        )
        .await;
        self.report(ToolName::new("git_add"), result.is_ok()).await;
        result
    }

    #[tool(
        description = "Creates a Git commit with the given message, optionally amending the previous commit. Clients that declare the tasks extension capability receive a task handle while pre-commit hooks run in the background",
        annotations(
            title = "Git Commit",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn git_commit(
        &self,
        Parameters(params): Parameters<CommitParams>,
    ) -> Result<CallToolResult, McpError> {
        let commit_message = match build_commit_message(&params) {
            Ok(message) => message,
            Err(errors) => {
                let text = errors
                    .into_iter()
                    .map(|error| format!("- {error}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                self.report(ToolName::new(COMMIT_TOOL), false).await;
                return Ok(CallToolResult::error(vec![ContentBlock::text(text)]));
            }
        };
        commit_once(
            self.workspace.clone(),
            self.events.clone(),
            &commit_message,
            params.amend,
        )
        .await
    }
}

/// Runs the commit command in `workspace` and reports the fact to the
/// runner: a `git_commit` success is the commit-fix workflow's
/// completion fact, so the event carries the command's outcome, not
/// the call's acceptance.
async fn commit_once(
    workspace: Directory,
    events: mpsc::Sender<ToolFinished>,
    message: &str,
    amend: bool,
) -> Result<CallToolResult, McpError> {
    let args: Vec<String> = if amend {
        ["commit", "--amend", "-m", message]
            .map(ToString::to_string)
            .to_vec()
    } else {
        ["commit", "-m", message].map(ToString::to_string).to_vec()
    };
    let operation = if amend {
        "git commit (amend)"
    } else {
        "git commit"
    };
    let result = command_result_args(workspace.as_path(), "git", &args, operation).await;
    let success = result.is_ok();
    if let Err(_lost) = events
        .send(ToolFinished {
            repo: workspace.clone(),
            tool: ToolName::new(COMMIT_TOOL),
            success,
            abort_reason: None,
        })
        .await
    {
        // The fact is lost: the runner no longer observes this
        // server, so the commit-fix workflow can never complete.
        // The agent still sees this call succeed — warn, so the lost
        // completion is diagnosable from the log.
        tracing::warn!(
            repo = %workspace,
            success,
            "the commit's outcome could not be reported to the \
             workflow runner; the fact is lost and the commit-fix \
             workflow cannot complete through it"
        );
    }
    result
}

impl GitServer {
    /// Reports a tool outcome to the workflow runner.
    async fn report(&self, tool: ToolName, success: bool) {
        self.report_finished(tool, success, None).await;
    }

    /// Reports an aborted commit-fix workflow to the runner.
    async fn report_abort(&self, reason: &str) {
        self.report_finished(ToolName::new(ABORT_TOOL), true, Some(reason.to_owned()))
            .await;
    }

    async fn report_finished(&self, tool: ToolName, success: bool, abort_reason: Option<String>) {
        let name = tool.clone();
        if let Err(_lost) = self
            .events
            .send(ToolFinished {
                repo: self.workspace.clone(),
                tool,
                success,
                abort_reason,
            })
            .await
        {
            // The fact is lost: the runner no longer observes this
            // server, so the workflow can never complete or abort.
            // The agent still sees this call succeed — warn, so the
            // lost completion is diagnosable from the log.
            tracing::warn!(
                repo = %self.workspace,
                tool = %name,
                success,
                "the git tool's outcome could not be reported to the \
                 workflow runner; the fact is lost and the workflow \
                 cannot complete or abort through it"
            );
        }
    }
}

impl ServerHandler for GitServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new("kid-agentic-coding-git", env!("CARGO_PKG_VERSION"))
                .with_title("Git Tools"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // SEP-2663: the server decides per-request whether to
        // materialize a task, but MUST NOT return one unless the
        // request declared the tasks extension capability. Pre-commit
        // hooks can run for minutes, so clients with task support get
        // a task handle and poll `tasks/get` while the hooks run.
        let client_supports_tasks = context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks());
        if client_supports_tasks && request.name.as_ref() == COMMIT_TOOL {
            let params: CommitParams = serde_json::from_value(serde_json::Value::Object(
                request.arguments.clone().unwrap_or_default(),
            ))
            .map_err(|error| {
                // The agent does not surface protocol errors; warn, so
                // the rejected call stays diagnosable from the log.
                tracing::warn!(
                    tool = %request.name,
                    message = %error,
                    "the git commit call carried invalid parameters"
                );
                McpError::invalid_params(error.to_string(), None)
            })?;
            let commit_message = match build_commit_message(&params) {
                Ok(message) => message,
                Err(errors) => {
                    let text = errors
                        .into_iter()
                        .map(|error| format!("- {error}"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    // A message that does not validate never runs: the
                    // commit fact is the failure.
                    tracing::warn!(
                        tool = %request.name,
                        problems = %text,
                        "the git commit call carried a message that does not validate"
                    );
                    self.report(ToolName::new(COMMIT_TOOL), false).await;
                    return Ok(CallToolResponse::Complete(CallToolResult::error(vec![
                        ContentBlock::text(text),
                    ])));
                }
            };
            let task = self.spawn_commit_task(commit_message, params.amend);
            return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
        }

        let name = request.name.clone();
        let tool_call_context =
            rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        match self.tool_router.call(tool_call_context).await {
            Ok(response) => Ok(response),
            // The agent does not surface protocol errors; warn, so the
            // failed call stays diagnosable from the log.
            Err(error) => {
                tracing::warn!(
                    tool = %name,
                    code = error.code.0,
                    message = %error.message,
                    "the git tool call failed"
                );
                Err(error)
            }
        }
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

#[derive(Debug)]
struct ProcessOutput {
    status: i32,
    stdout: String,
    stderr: String,
}

/// The error data a failed git command reports, typed so a wrong key
/// is a compile error instead of a silent runtime mismatch.
#[derive(Serialize)]
struct ProcessFailure<'a> {
    status: i32,
    stdout: &'a str,
    stderr: &'a str,
}

/// The error data a failed operation reports, typed so a wrong key is
/// a compile error instead of a silent runtime mismatch.
#[derive(Serialize)]
struct ErrorReason<'a> {
    reason: &'a str,
}

/// Serializes a typed error payload for [`McpError::internal_error`].
fn error_data(payload: &impl Serialize) -> Option<serde_json::Value> {
    Some(serde_json::to_value(payload).expect("typed error payloads serialize"))
}

async fn command_result(
    workspace: &Path,
    program: &str,
    args: &[&str],
    operation: &str,
) -> Result<CallToolResult, McpError> {
    let args = args.iter().map(ToString::to_string).collect::<Vec<_>>();
    command_result_args(workspace, program, &args, operation).await
}

async fn command_result_args(
    workspace: &Path,
    program: &str,
    args: &[String],
    operation: &str,
) -> Result<CallToolResult, McpError> {
    let output = run_process(workspace, program, args, operation).await?;
    if output.status == 0 {
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "{}{}",
            output.stdout, output.stderr
        ))]))
    } else {
        Err(McpError::internal_error(
            format!("{operation} failed: {}", output.stderr.trim()),
            error_data(&ProcessFailure {
                status: output.status,
                stdout: &output.stdout,
                stderr: &output.stderr,
            }),
        ))
    }
}

async fn run_process(
    workspace: &Path,
    program: &str,
    args: &[String],
    operation: &str,
) -> Result<ProcessOutput, McpError> {
    // `kill_on_drop` ties the child's life to the await: a cancelled
    // task drops the future, and the dropped child takes the running
    // git command — pre-commit hook included — with it, instead of
    // leaving an orphaned commit behind.
    let child = Command::new(program)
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
            let reason = if err.kind() == std::io::ErrorKind::NotFound {
                "git is not installed".to_owned()
            } else {
                err.to_string()
            };
            McpError::internal_error(
                format!("failed to execute {operation}"),
                error_data(&ErrorReason { reason: &reason }),
            )
        })?;
    let output = child.wait_with_output().await.map_err(|err| {
        McpError::internal_error(
            format!("failed to run {operation}"),
            error_data(&ErrorReason {
                reason: &err.to_string(),
            }),
        )
    })?;

    Ok(ProcessOutput {
        status: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::AbortReason;
    use serde_json::json;
    use std::process::Command;
    use std::{env, fs, process};

    fn temp_git_repo(name: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-git-tools-{name}-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        for (args, operation) in [
            (["init", "--quiet", "--initial-branch=main"], "git init"),
            (
                ["config", "user.email", "test@example.com"],
                "git config user.email",
            ),
            (["config", "user.name", "Test"], "git config user.name"),
        ] {
            let output = Command::new("git")
                .args(args)
                .current_dir(&directory)
                .output()
                .expect("git runs");
            assert!(output.status.success(), "{operation} runs");
        }
        directory
    }

    #[tokio::test]
    async fn command_result_includes_stderr_when_command_fails() {
        let directory = temp_git_repo("fail");
        let error = command_result(
            &directory,
            "sh",
            &["-c", "printf 'commit failed' >&2; exit 1"],
            "git commit",
        )
        .await
        .expect_err("the failed command is an error");

        assert!(
            error
                .to_string()
                .contains("git commit failed: commit failed")
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn command_result_runs_in_the_bound_workspace() {
        let directory = temp_git_repo("cwd");
        let result = command_result(
            &directory,
            "git",
            &["rev-parse", "--show-toplevel"],
            "git rev-parse",
        )
        .await
        .expect("git runs in the bound directory");

        assert_eq!(
            result.content[0]
                .as_text()
                .expect("the result is text")
                .text
                .trim(),
            directory.display().to_string()
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn git_commit_reports_success_and_failure_events() {
        let directory = temp_git_repo("commit-events");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        // Nothing staged: the commit fails and the event says so.
        let result = server
            .git_commit(Parameters(CommitParams {
                commit_type: CommitType::new("feat").expect("a valid commit type"),
                scope: None,
                description: "Add a file".to_owned(),
                body: "Add the file.".to_owned(),
                breaking_change_note: None,
                amend: false,
            }))
            .await
            .expect_err("committing nothing fails");
        assert!(error_mentions_nothing_to_commit(&result));

        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_commit", false);

        // Stage a file: the commit succeeds and the event says so.
        fs::write(directory.join("file.txt"), "content").expect("write file");
        let _ = Command::new("git")
            .args(["add", "file.txt"])
            .current_dir(&directory)
            .output();
        let result = server
            .git_commit(Parameters(CommitParams {
                commit_type: CommitType::new("feat").expect("a valid commit type"),
                scope: None,
                description: "Add a file".to_owned(),
                body: "Add the file.".to_owned(),
                breaking_change_note: None,
                amend: false,
            }))
            .await
            .expect("the commit succeeds");
        assert!(!result.is_error.unwrap_or(true));

        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_commit", true);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn git_commit_validation_errors_report_a_failure_event() {
        let directory = temp_git_repo("commit-validation");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server
            .git_commit(Parameters(CommitParams {
                commit_type: CommitType::new("feat").expect("a valid commit type"),
                scope: None,
                description: "Invalid body".to_owned(),
                body: "   ".to_owned(),
                breaking_change_note: None,
                amend: false,
            }))
            .await
            .expect("the tool call itself succeeds");
        assert!(result.is_error.unwrap_or(false));
        assert!(result_text(&result).contains("commit body must not be empty"));

        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_commit", false);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn commit_fix_abort_reports_the_reason() {
        let directory = temp_git_repo("abort");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server
            .commit_fix_abort(Parameters(AbortParams {
                reason: AbortReason::new("the change does not compile")
                    .expect("a valid abort reason"),
            }))
            .await
            .expect("the abort succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("commit-fix workflow aborted"));

        let event = receiver.recv().await.expect("the abort event arrives");
        assert_eq!(event.tool.as_str(), ABORT_TOOL);
        assert!(event.success);
        assert_eq!(
            event.abort_reason.as_deref(),
            Some("the change does not compile")
        );

        // A blank reason is rejected by the newtype at deserialization.
        assert!(AbortReason::new("   ").is_err());
        // The wire format is written by hand on purpose: a blank
        // reason is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<AbortParams>(json!({ "reason": "   " }))
            .expect_err("a blank reason is invalid");
        assert!(error.to_string().contains("must be a non-empty string"));
        let _ = fs::remove_dir_all(directory);
    }

    fn error_mentions_nothing_to_commit(error: &McpError) -> bool {
        error.to_string().contains("git commit failed")
    }

    fn assert_git_finished(event: ToolFinished, tool: &str, success: bool) {
        assert_eq!(event.tool.as_str(), tool);
        assert_eq!(event.success, success);
        assert_eq!(event.abort_reason, None);
    }

    fn result_text(result: &CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect()
    }

    #[test]
    fn server_names_are_stable_for_the_agent() {
        assert_eq!(crate::SERVER_NAME, "git-commit-fix-close-tools");
        assert_eq!(COMMIT_TOOL, "git_commit");
        assert_eq!(ABORT_TOOL, "commit_fix_abort");
    }

    #[tokio::test]
    async fn commit_as_task_completes_and_reports_the_fact() {
        let directory = temp_git_repo("commit-task");
        fs::write(directory.join("file.txt"), "content").expect("write file");
        let _ = Command::new("git")
            .args(["add", "file.txt"])
            .current_dir(&directory)
            .output();
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        // Pre-commit hooks can run for minutes: the task handle comes
        // back immediately, while the command runs in the background.
        let task = server.spawn_commit_task(
            build_commit_message(&CommitParams {
                commit_type: CommitType::new("feat").expect("a valid commit type"),
                scope: None,
                description: "Add a file".to_owned(),
                body: "Add the file.".to_owned(),
                breaking_change_note: None,
                amend: false,
            })
            .expect("a valid commit message"),
            false,
        );
        assert!(
            receiver.try_recv().is_err(),
            "the fact waits for the command, not for the task handle"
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
        let detailed = detailed.expect("the task reached a terminal state");
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());

        // The completion fact travels only once the command ended: the
        // runner learns the commit succeeded, hooks included.
        let event = receiver.recv().await.expect("the commit fact arrives");
        assert_git_finished(event, COMMIT_TOOL, true);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn a_cancelled_commit_task_reports_no_fact() {
        let directory = temp_git_repo("commit-task-cancelled");
        // A pre-commit hook that sleeps: the commit blocks in the hook,
        // the way long-running hooks block, and the cancellation wins
        // the race against the command's outcome deterministically.
        let hook = directory.join(".git/hooks/pre-commit");
        fs::write(&hook, "#!/bin/sh\nsleep 5\n").expect("write hook");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&hook, fs::Permissions::from_mode(0o755))
                .expect("make the hook executable");
        }
        fs::write(directory.join("file.txt"), "content").expect("write file");
        let _ = Command::new("git")
            .args(["add", "file.txt"])
            .current_dir(&directory)
            .output();
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let task = server.spawn_commit_task("feat: a slow commit".to_owned(), false);
        server
            .tasks
            .cancel_task(&task.task_id)
            .expect("the task is cancelled");

        let mut cancelled = false;
        for _ in 0..100 {
            let state = server
                .tasks
                .get_task(&task.task_id)
                .expect("the task exists");
            if state.status().is_terminal() {
                assert_eq!(rmcp::model::TaskStatus::Cancelled, state.status());
                cancelled = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(cancelled, "the cancelled task reaches a terminal state");

        // A commit that never ran is not a completion fact: the runner
        // observes nothing, and the entry tool stays pending.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            receiver.try_recv().is_err(),
            "a cancelled commit reports no fact"
        );
        let _ = fs::remove_dir_all(directory);
    }
}
