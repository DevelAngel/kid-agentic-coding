//! The write server: staging, committing, and the commit-fix abort,
//! in the repository the server is bound to.
//!
//! This is the half the write policy gates: a session receives this
//! server only when a human has approved writes for it. `git_add`
//! stages a path and `git_commit` creates the commit — its success is
//! the commit-fix workflow's completion fact; `commit_fix_abort`
//! abandons the workflow instead, carrying the agent's reason to the
//! caller. Every tool's outcome is reported over the
//! [`tokio::sync::mpsc`] channel the caller supplies; the runner
//! observes it in-process, by wire name, and routes it to the fix
//! that owns the repository the server is bound to.
//!
//! A `git_commit` call also runs as an MCP task (SEP-2663) for
//! clients that declare the tasks extension capability: the commit
//! runs in the background and the client polls `tasks/get`.
//!
//! The server is bound to the directory the caller validated: the
//! tools run `git` in that directory without re-checking it.
//! [`serve`] starts it over Streamable HTTP on an ephemeral loopback
//! port.

use crate::commit::{CommitParams, build_commit_message};
use crate::http::{self, RunningServer};
use crate::{Directory, ToolFinished, ToolName, command_result_args, commit_once};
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
use std::future::Future;
use tokio::sync::mpsc;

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
    use std::path::PathBuf;
    use thiserror::Error;

    /// The `git_add` tool's parameters.
    #[derive(Deserialize, JsonSchema)]
    pub(crate) struct AddParams {
        /// File or directory path relative to the workspace root.
        pub(crate) path: PathBuf,
    }

    /// The `commit_fix_abort` tool's parameters.
    #[derive(Deserialize, JsonSchema)]
    pub(crate) struct AbortParams {
        /// Why the commit cannot be made; the reason the caller
        /// receives as the workflow's error.
        pub(crate) reason: AbortReason,
    }

    /// Why the commit-fix workflow is aborted.
    ///
    /// The reason validates itself on construction and on
    /// deserialization: it must be non-blank, so the caller never
    /// receives an empty reason.
    #[derive(Clone, Debug, Deserialize, JsonSchema)]
    #[serde(try_from = "String")]
    pub(crate) struct AbortReason(String);

    impl AbortReason {
        /// Creates the reason from a non-blank string.
        pub(crate) fn new(value: &str) -> Result<Self, AbortReasonError> {
            let value = value.trim();
            if value.is_empty() {
                Err(AbortReasonError)
            } else {
                Ok(Self(value.to_owned()))
            }
        }

        /// The reason.
        #[must_use]
        pub(crate) fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for AbortReason {
        type Error = AbortReasonError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// A blank abort reason.
    #[derive(Debug, Error)]
    #[error("the abort reason must not be blank")]
    pub(crate) struct AbortReasonError;
}
use wire::{AbortParams, AddParams};

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "git-write-tools";

/// The tool whose success completes the commit-fix workflow.
pub const COMMIT_TOOL: &str = "git_commit";

/// The tool whose call aborts the commit-fix workflow.
pub const ABORT_TOOL: &str = "commit_fix_abort";

/// The write git tools server, bound to a validated directory.
#[derive(Clone)]
pub struct GitWriteServer {
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
    /// The MCP task manager backing the commit tool: the commit runs
    /// a git command, so clients with the tasks extension capability
    /// receive a task handle and poll `tasks/get` while it runs.
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GitWriteServer {
    /// Creates the write server for `workspace`, reporting tool
    /// outcomes to `events`.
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

    /// Reports a tool outcome to the workflow runner.
    async fn report(&self, tool: ToolName, success: bool) {
        crate::report_finished(&self.events, &self.workspace, tool, success, None).await;
    }

    /// Reports the abort: the agent's reason rides the fact, and the
    /// runner answers the workflow's caller with it.
    async fn report_abort(&self, reason: &str) {
        crate::report_finished(
            &self.events,
            &self.workspace,
            ToolName::new(ABORT_TOOL),
            true,
            Some(reason.to_owned()),
        )
        .await;
    }

    /// Spawns the commit as an MCP task (SEP-2663): the commit runs
    /// in the background and the client polls `tasks/get` for the
    /// result.
    fn spawn_commit_task(&self, params: CommitParams) -> Task {
        let events = self.events.clone();
        let workspace = self.workspace.clone();
        let start_message = if params.amend {
            "amending the commit".to_owned()
        } else {
            "creating the commit".to_owned()
        };
        self.tasks.spawn(
            TaskOptions::new().with_status_message(start_message),
            move |ctx| {
                Box::pin(async move {
                    tokio::select! {
                        _ = ctx.cancelled() => Err(TaskExit::Cancelled),
                        result = commit_with_params(workspace, events, params) => {
                            ctx.set_status_message(match &result {
                                Ok(result) if result.is_error == Some(true) => {
                                    "the commit was rejected".to_owned()
                                }
                                Ok(_) => "the commit was created".to_owned(),
                                Err(_) => "the commit failed".to_owned(),
                            });
                            result.map_err(TaskExit::from)
                        }
                    }
                })
            },
        )
    }
}

/// Serves the git write tools over Streamable HTTP on an ephemeral
/// loopback port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(GitWriteServer::new(events, workspace)).await
}

/// Validates the commit message and runs the commit, reporting the
/// outcome to the workflow runner: the shared body of the
/// `git_commit` tool and its task path, so both report the same
/// facts — a message-level rejection is an error result with a
/// failure event, and the command's outcome is the event either way.
async fn commit_with_params(
    workspace: Directory,
    events: mpsc::Sender<ToolFinished>,
    params: CommitParams,
) -> Result<CallToolResult, McpError> {
    let message = match build_commit_message(&params) {
        Ok(message) => message,
        Err(errors) => {
            crate::report_finished(&events, &workspace, ToolName::new(COMMIT_TOOL), false, None)
                .await;
            let text = errors
                .into_iter()
                .map(|error| format!("- {error}"))
                .collect::<Vec<_>>()
                .join("\n");
            return Ok(CallToolResult::error(vec![ContentBlock::text(text)]));
        }
    };
    commit_once(workspace, events, &message, params.amend).await
}

#[tool_router]
impl GitWriteServer {
    #[tool(
        description = "Aborts the commit-fix workflow, giving the reason the commit cannot be made",
        annotations(
            title = "Commit Fix Abort",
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
        let reason = params.reason.as_str().to_owned();
        self.report_abort(&reason).await;
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "the commit-fix workflow was aborted: {reason}"
        ))]))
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
        let path = params.path.to_string_lossy().into_owned();
        let result = command_result_args(
            self.workspace.as_path(),
            "git",
            &["add".to_owned(), path],
            "git add",
        )
        .await;
        self.report(ToolName::new("git_add"), result.is_ok()).await;
        result
    }

    #[tool(
        description = "Creates a Git commit with the given message, optionally amends the previous commit, and closes the commit-fix session",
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
        commit_with_params(self.workspace.clone(), self.events.clone(), params).await
    }
}

impl ServerHandler for GitWriteServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new("kid-agentic-coding-git-write", env!("CARGO_PKG_VERSION"))
                .with_title("Git Write Tools"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // SEP-2663: the server decides per-request whether to
        // materialize a task, but MUST NOT return one unless the
        // request declared the tasks extension capability. The commit
        // runs a git command, so a client with task support gets a
        // task handle and polls `tasks/get`; the other tools are fast
        // and stay on the ordinary call path.
        let client_supports_tasks = context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks());
        if client_supports_tasks && request.name.as_ref() == COMMIT_TOOL {
            let params: CommitParams = serde_json::from_value(serde_json::Value::Object(
                request.arguments.clone().unwrap_or_default(),
            ))
            .map_err(|error| McpError::invalid_params(error.to_string(), None))?;
            let task = self.spawn_commit_task(params);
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
                    "the git write tool call failed"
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::CommitType;
    use crate::tests::{assert_git_finished, temp_git_repo};
    use std::collections::HashSet;
    use std::fs;
    use std::process::Command;

    fn commit_params(description: &str, body: &str) -> CommitParams {
        CommitParams {
            commit_type: CommitType::new("feat").expect("a valid commit type"),
            scope: None,
            description: description.to_owned(),
            body: body.to_owned(),
            breaking_change_note: None,
            amend: false,
        }
    }

    fn stage_file(directory: &std::path::Path, name: &str) {
        fs::write(directory.join(name), "content").expect("write file");
        let output = Command::new("git")
            .args(["add", name])
            .current_dir(directory)
            .output()
            .expect("git add runs");
        assert!(output.status.success(), "git add runs");
    }

    #[test]
    fn the_write_server_exposes_exactly_the_write_tools() {
        let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
        let directory = temp_git_repo("write-tools");
        let server = GitWriteServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );
        let names: HashSet<_> = server
            .tool_router
            .list_all()
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();

        assert_eq!(
            names,
            HashSet::from([
                "commit_fix_abort".to_owned(),
                "git_add".to_owned(),
                "git_commit".to_owned(),
            ])
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn the_git_commit_tool_commits_and_reports_the_event() {
        let directory = temp_git_repo("commit-event");
        stage_file(&directory, "file.txt");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitWriteServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server
            .git_commit(Parameters(commit_params("Add a file", "Add the file.")))
            .await
            .expect("the commit succeeds");
        assert!(!result.is_error.unwrap_or(true));
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_commit", true);

        let log = Command::new("git")
            .args(["log", "-1", "--pretty=%s"])
            .current_dir(&directory)
            .output()
            .expect("git log runs");
        assert_eq!(
            String::from_utf8_lossy(&log.stdout).trim(),
            "feat: add a file"
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn the_git_commit_tool_reports_validation_errors_without_committing() {
        let directory = temp_git_repo("commit-invalid");
        stage_file(&directory, "file.txt");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitWriteServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server
            .git_commit(Parameters(commit_params("Invalid body", "   ")))
            .await
            .expect("the validation error is a tool result");
        assert_eq!(result.is_error, Some(true));
        let text = result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("commit body must not be empty"));
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_commit", false);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn the_abort_tool_reports_the_reason() {
        let directory = temp_git_repo("abort-event");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitWriteServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server
            .commit_fix_abort(Parameters(wire::AbortParams {
                reason: wire::AbortReason::new("the change cannot be committed")
                    .expect("a non-blank reason"),
            }))
            .await
            .expect("the abort succeeds");
        assert!(!result.is_error.unwrap_or(true));
        let event = receiver.recv().await.expect("an abort event arrives");
        assert_eq!(event.tool.as_str(), "commit_fix_abort");
        assert!(event.success);
        assert_eq!(
            event.abort_reason.as_deref(),
            Some("the change cannot be committed")
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn a_blank_abort_reason_is_rejected() {
        assert!(wire::AbortReason::new("   ").is_err());
        let reason = wire::AbortReason::new("  the commit fails  ").expect("a non-blank reason");
        assert_eq!(reason.as_str(), "the commit fails");
    }

    #[tokio::test]
    async fn a_commit_task_completes_and_polls_to_result() {
        let directory = temp_git_repo("commit-task");
        stage_file(&directory, "file.txt");
        let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitWriteServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        // The commit runs fast, but the task path is what is under
        // test: the handle comes back immediately, the result through
        // polling.
        let task = server.spawn_commit_task(commit_params("Add a file", "Add the file."));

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
        let _ = fs::remove_dir_all(directory);
    }
}
