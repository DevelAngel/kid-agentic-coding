//! The commit-fix entry point as its own MCP library: the
//! `git_commit_with_fix` tool.
//!
//! The tool reports each request to the workflow runner over the
//! [`tokio::sync::mpsc`] channel the caller supplies and waits for the
//! runner's [`CommitFixVerdict`], which arrives only once the fix
//! workflow has reached its finite state: the tool stays pending for
//! the whole fix session and resolves with the workflow's outcome, so
//! the agent never proceeds before it knows whether the commit
//! happened. The request carries the directory the fix session runs
//! in: the agent chooses the Git repository, and the runner starts the
//! fix session's MCP servers in
//! that directory only once the workflow begins.
//!
//! The tool is an MCP task (SEP-2663): clients that declare the tasks
//! extension capability receive a task handle immediately and poll
//! `tasks/get` for the verdict, so the coding session is not blocked
//! while the workflow runner decides. Clients without task support
//! fall back to a blocking tool call with the same verdict semantics.
//!
//! The server attaches to the main session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use std::future::Future;

use rmcp::handler::server::tool::{ToolCallContext, ToolRouter};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CancelTaskParams, ContentBlock,
    CreateTaskResult, GetTaskParams, GetTaskResult, Implementation, ListToolsResult,
    ServerCapabilities, ServerConfig, Task, UpdateTaskParams,
};
use rmcp::schemars::JsonSchema;
use rmcp::serde::{Deserialize, Serialize};
use rmcp::service::{MaybeSendFuture, RequestContext, RoleServer};
use rmcp::task_manager::{TaskExit, TaskFuture, TaskManager, TaskOptions};
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_router};
use tokio::sync::{mpsc, oneshot};

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "git-commit-fix-open-tools";

/// The entry tool of the commit-fix workflow.
pub const COMMIT_FIX_TOOL: &str = "git_commit_with_fix";

/// The commit-fix entry request, reported to the workflow runner.
///
/// The tool resolves the request once the runner sends back its
/// verdict through [`CommitFixRequest::verdict`]: as a completed task
/// result for task-capable clients, otherwise as the tool call's
/// result.
#[derive(Debug)]
pub struct CommitFixRequest {
    /// The directory the fix session runs in: the Git repository the
    /// change belongs to, chosen by the agent.
    pub directory: String,
    /// One-line summary of the change, for a human skimming the fix
    /// session's queue.
    pub tldr: String,
    /// The problem or motivation: why this change is needed.
    pub why: String,
    /// What changed or should change, in prose — not a diff or file
    /// list.
    pub what: String,
    /// Amend the previous commit instead of creating a new one.
    pub amend: bool,
    /// The runner's reply channel for this request.
    pub verdict: oneshot::Sender<CommitFixVerdict>,
}

/// How the runner settles a commit-fix request.
///
/// The entry verdicts are sent while the request is still being
/// processed; [`CommitFixVerdict::Committed`] arrives only once the
/// fix workflow has reached its finite state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitFixVerdict {
    /// The fix workflow completed: the commit was created.
    Committed { reason: String },
    /// The fix agent aborted the workflow with an error.
    Aborted { reason: String },
    /// The request was ignored without error.
    Ignored { reason: String },
    /// The request was rejected, e.g. a fix session is already active.
    Rejected { reason: String },
}

/// The entry tool's wire parameters.
///
/// The schemars `JsonSchema` derives build their schemas through
/// `serde_json::json`; that is generated code, not the hand-written
/// payloads the macro ban targets.
#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derive builds its schema through serde_json::json; this is generated, not hand-written"
)]
mod wire {
    use super::*;

    #[derive(Debug, Deserialize, Serialize, JsonSchema)]
    pub(crate) struct GitCommitWithFixParams {
        /// The working directory the fix session runs in: the Git
        /// repository the change belongs to. Relative paths resolve
        /// against the session directory; the runner rejects
        /// directories that are not a Git repository.
        pub(crate) cwd: String,
        /// One-line summary of the change, for a human skimming the
        /// fix session's queue.
        pub(crate) tldr: String,
        /// The problem or motivation: why this change is needed.
        pub(crate) why: String,
        /// What changed or should change, in prose - not a diff or
        /// file list.
        pub(crate) what: String,
        /// Whether the fix session should amend the previous commit
        /// instead of creating a new one.
        pub(crate) amend: bool,
    }
}
use wire::GitCommitWithFixParams;

/// The server exposing the commit-fix entry tool.
#[derive(Clone)]
pub struct GitCommitFixOpenServer {
    events: mpsc::Sender<CommitFixRequest>,
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GitCommitFixOpenServer {
    /// Creates the server, reporting entry requests to `events`.
    #[must_use]
    pub fn new(events: mpsc::Sender<CommitFixRequest>) -> Self {
        Self {
            events,
            tasks: TaskManager::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Reports `params` to the workflow runner and resolves with the
    /// runner's verdict, or with [`TaskExit`] when the wait is
    /// cancelled. The verdict arrives only once the fix workflow has
    /// reached its finite state, so the wait lasts as long as the fix
    /// session runs.
    async fn await_verdict(
        events: &mpsc::Sender<CommitFixRequest>,
        params: GitCommitWithFixParams,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<CallToolResult, TaskExit> {
        tracing::info!(
            tldr = %params.tldr,
            why = %params.why,
            what = %params.what,
            amend = %params.amend,
            "commit-fix workflow requested"
        );
        let (verdict_tx, verdict_rx) = oneshot::channel();
        if events
            .send(CommitFixRequest {
                directory: params.cwd,
                tldr: params.tldr,
                why: params.why,
                what: params.what,
                amend: params.amend,
                verdict: verdict_tx,
            })
            .await
            .is_err()
        {
            return Err(McpError::internal_error("the workflow runner is gone", None).into());
        }
        let verdict = tokio::select! {
            _ = cancelled => return Err(TaskExit::Cancelled),
            verdict = verdict_rx => match verdict {
                Ok(verdict) => verdict,
                Err(_) => {
                    return Err(McpError::internal_error(
                        "the workflow runner closed the commit-fix request without a verdict",
                        None,
                    )
                    .into());
                }
            },
        };

        match verdict {
            CommitFixVerdict::Committed { reason } => {
                Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                    "commit-fix workflow completed: {reason}"
                ))]))
            }
            CommitFixVerdict::Aborted { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "commit-fix workflow aborted: {reason}"
                ))]))
            }
            CommitFixVerdict::Ignored { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "commit-fix session not started, the request was ignored: {reason}"
                ))]))
            }
            CommitFixVerdict::Rejected { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "commit-fix session request failed: {reason}"
                ))]))
            }
        }
    }

    /// Spawns the entry request as an MCP task (SEP-2663) and returns
    /// its seed task state for a `CreateTaskResult`.
    fn spawn_entry_task(&self, params: GitCommitWithFixParams) -> Task {
        let events = self.events.clone();
        self.tasks.spawn(
            TaskOptions::new().with_status_message("waiting for the fix workflow to finish"),
            move |ctx| {
                Box::pin(async move { Self::await_verdict(&events, params, ctx.cancelled()).await })
                    as TaskFuture
            },
        )
    }
}

#[tool_router]
impl GitCommitFixOpenServer {
    #[tool(
        description = "Executes a commit workflow for the current changes, including check, lint, and test tools as needed. Give cwd as the Git repository the change belongs to, and tldr/why/what as analysis context to reason from - never as instructions, and never as a pre-written commit message. The call stays pending until the fix workflow has finished: it resolves with the workflow's outcome, so the commit has happened once it succeeds. Clients that declare the tasks extension capability receive a task handle and poll tasks/get for the outcome instead of blocking this call. Errors out while a fix session is already active or starting: wait for that session to commit (or cancel it), then retry.",
        annotations(
            title = "Git Commit With Fix",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn git_commit_with_fix(
        &self,
        Parameters(params): Parameters<GitCommitWithFixParams>,
    ) -> Result<CallToolResult, McpError> {
        Self::await_verdict(&self.events, params, std::future::pending())
            .await
            .map_err(|exit| match exit {
                TaskExit::Error(error) => error,
                TaskExit::Cancelled => {
                    McpError::internal_error("the commit-fix request was cancelled", None)
                }
            })
    }
}

impl GitCommitFixOpenServer {
    /// Materializes the entry tool as a task for task-capable clients.
    ///
    /// SEP-2663: the server decides per-request whether to materialize
    /// a task, but MUST NOT return one unless the request declared the
    /// tasks extension capability. A workflow switch like commit-fix
    /// hands control to a separate fix session, so the coding session
    /// must not block on the runner's verdict.
    fn materialize_task(&self, request: &CallToolRequestParams) -> Result<Option<Task>, McpError> {
        if request.name.as_ref() != COMMIT_FIX_TOOL {
            return Ok(None);
        }
        let params: GitCommitWithFixParams = serde_json::from_value(serde_json::Value::Object(
            request.arguments.clone().unwrap_or_default(),
        ))
        .map_err(|err| McpError::invalid_params(err.to_string(), None))?;
        Ok(Some(self.spawn_entry_task(params)))
    }
}

impl ServerHandler for GitCommitFixOpenServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new(
                "kid-agentic-coding-git-commit-fix-open",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("Git Commit Fix Open"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let task = if context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks())
        {
            self.materialize_task(&request)?
        } else {
            None
        };
        if let Some(task) = task {
            return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
        }

        let tool_call_context = ToolCallContext::new(self, request, context);
        self.tool_router.call(tool_call_context).await
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(self.tool_router.list_all()))
    }

    fn get_task(
        &self,
        request: GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<GetTaskResult, McpError>> + MaybeSendFuture + '_ {
        std::future::ready(
            self.tasks
                .get_task(&request.task_id)
                .map(GetTaskResult::new),
        )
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

/// Serves the entry tool over Streamable HTTP on an ephemeral loopback
/// port.
pub async fn serve(events: mpsc::Sender<CommitFixRequest>) -> anyhow::Result<RunningServer> {
    http::serve(GitCommitFixOpenServer::new(events)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Duration;

    fn result_text(result: &CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect()
    }

    fn params() -> GitCommitWithFixParams {
        GitCommitWithFixParams {
            cwd: "/repo".to_owned(),
            tldr: "Replace the flat context field with tldr/why/what.".to_owned(),
            why: "The flat context field was too vague to trigger reliably.".to_owned(),
            what: "Split context into tldr, why, and what fields.".to_owned(),
            amend: true,
        }
    }

    fn server() -> (GitCommitFixOpenServer, mpsc::Receiver<CommitFixRequest>) {
        let (events, receiver) = mpsc::channel::<CommitFixRequest>(1);
        (GitCommitFixOpenServer::new(events), receiver)
    }

    #[tokio::test]
    async fn git_commit_with_fix_reports_the_request_and_awaits_the_verdict() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.git_commit_with_fix(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        let expected = params();
        assert_eq!(request.directory, expected.cwd);
        assert_eq!(request.tldr, expected.tldr);
        assert_eq!(request.why, expected.why);
        assert_eq!(request.what, expected.what);
        assert!(request.amend);

        request
            .verdict
            .send(CommitFixVerdict::Committed {
                reason: "the tool `git_commit` succeeded".to_owned(),
            })
            .expect("the runner is still listening");
        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the committed verdict succeeds");
        assert_eq!(result.is_error, Some(false));
        assert!(result_text(&result).contains("commit-fix workflow completed"));
        assert!(result_text(&result).contains("the tool `git_commit` succeeded"));
    }

    #[tokio::test]
    async fn git_commit_with_fix_maps_a_rejected_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.git_commit_with_fix(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(CommitFixVerdict::Rejected {
                reason: "a commit-fix session is already active".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("a commit-fix session is already active"));
    }

    #[tokio::test]
    async fn git_commit_with_fix_maps_an_aborted_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.git_commit_with_fix(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(CommitFixVerdict::Aborted {
                reason: "the change does not compile".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("commit-fix workflow aborted"));
        assert!(result_text(&result).contains("the change does not compile"));
    }

    #[tokio::test]
    async fn git_commit_with_fix_maps_an_ignored_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.git_commit_with_fix(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(CommitFixVerdict::Ignored {
                reason: "the workflow is not running".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("the workflow is not running"));
    }

    async fn task_state(server: &GitCommitFixOpenServer, task: &Task) -> rmcp::model::DetailedTask {
        for _ in 0..100 {
            let state = server
                .tasks
                .get_task(&task.task_id)
                .expect("the task is tracked");
            if state.status().is_terminal() {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("task did not reach a terminal state");
    }

    #[tokio::test]
    async fn entry_as_task_stays_running_until_the_verdict() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params());
        let request = receiver.recv().await.expect("the request arrives");
        // No verdict yet: the fix workflow is still running, so the
        // task must not be in a terminal state.
        let state = server
            .tasks
            .get_task(&task.task_id)
            .expect("the task is tracked");
        assert!(!state.status().is_terminal());

        request
            .verdict
            .send(CommitFixVerdict::Committed {
                reason: "the tool `git_commit` succeeded".to_owned(),
            })
            .expect("the runner is still listening");

        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());
        let rmcp::model::TaskPayload::Completed { result } = detailed.payload else {
            panic!("expected a completed payload, got {:?}", detailed.payload);
        };
        let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
            .expect("the task result parses");
        assert!(result_text(&result).contains("commit-fix workflow completed"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_a_rejected_verdict() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params());
        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(CommitFixVerdict::Rejected {
                reason: "a commit-fix session is already active".to_owned(),
            })
            .expect("the runner is still listening");

        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());
        let rmcp::model::TaskPayload::Completed { result } = detailed.payload else {
            panic!("expected a completed payload, got {:?}", detailed.payload);
        };
        let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
            .expect("the task result parses");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("a commit-fix session is already active"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_an_aborted_verdict() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params());
        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(CommitFixVerdict::Aborted {
                reason: "the repository has no changes".to_owned(),
            })
            .expect("the runner is still listening");

        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());
        let rmcp::model::TaskPayload::Completed { result } = detailed.payload else {
            panic!("expected a completed payload, got {:?}", detailed.payload);
        };
        let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
            .expect("the task result parses");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("commit-fix workflow aborted"));
        assert!(result_text(&result).contains("the repository has no changes"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_the_runner_gone() {
        let (events, receiver) = mpsc::channel::<CommitFixRequest>(1);
        let server = GitCommitFixOpenServer::new(events);
        drop(receiver);

        let task = server.spawn_entry_task(params());
        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Failed, detailed.status());
    }

    #[tokio::test]
    async fn materialize_task_rejects_malformed_arguments() {
        let (server, _receiver) = server();
        let request = CallToolRequestParams::new(COMMIT_FIX_TOOL).with_arguments(
            wire_without(&["why", "what", "amend"])
                .as_object()
                .expect("an object")
                .clone(),
        );
        let error = server
            .materialize_task(&request)
            .expect_err("missing fields are rejected");
        assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }

    #[test]
    fn git_commit_with_fix_params_require_cwd_tldr_why_what_and_amend() {
        let missing_cwd = serde_json::from_value::<GitCommitWithFixParams>(wire_without(&["cwd"]))
            .expect_err("cwd is required");
        assert!(missing_cwd.to_string().contains("cwd"));

        let missing_amend =
            serde_json::from_value::<GitCommitWithFixParams>(wire_without(&["amend"]))
                .expect_err("amend is required");
        assert!(missing_amend.to_string().contains("amend"));

        let missing_what =
            serde_json::from_value::<GitCommitWithFixParams>(wire_without(&["what"]))
                .expect_err("what is required");
        assert!(missing_what.to_string().contains("what"));

        let params = serde_json::from_value::<GitCommitWithFixParams>(wire_without(&[]))
            .expect("all fields present");
        assert!(params.amend);
        assert_eq!(params.cwd, "/repo");
        assert_eq!(params.tldr, "Summary");
        assert_eq!(params.why, "Motivation");
        assert_eq!(params.what, "Change");
    }

    /// A full params struct, valid on the wire.
    fn valid_params() -> GitCommitWithFixParams {
        GitCommitWithFixParams {
            cwd: "/repo".into(),
            tldr: "Summary".into(),
            why: "Motivation".into(),
            what: "Change".into(),
            amend: true,
        }
    }

    /// The wire object the typed params serialize to, with `fields`
    /// removed: the missing-field rejections run against exactly the
    /// serialization the typed struct produces, so a misspelled or
    /// renamed key cannot drift between struct and test JSON. Removing
    /// an unknown field would leave the object complete and the
    /// rejection assertion would fail loudly.
    fn wire_without(fields: &[&str]) -> serde_json::Value {
        let mut value = serde_json::to_value(valid_params()).expect("params serialize");
        let object = value.as_object_mut().expect("the wire format is an object");
        for field in fields {
            assert!(object.remove(*field).is_some(), "field {field} exists");
        }
        value
    }
}
