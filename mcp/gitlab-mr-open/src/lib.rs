//! The gitlab-mr entry point as its own MCP library: the
//! `open_gitlab_mr` tool.
//!
//! The tool reports each request to the workflow runner over the
//! [`tokio::sync::mpsc`] channel the caller supplies and waits for the
//! runner's [`GitlabMrVerdict`], which arrives only once the gitlab-mr
//! workflow has reached its finite state: the tool stays pending for
//! the whole gitlab-mr session and resolves with the workflow's
//! outcome, so the calling agent never proceeds before it has the
//! verdict — a pass with the report, or the reason as the error. The
//! request carries the directory the gitlab-mr session runs in, the
//! change the merge request describes, and — when the caller names
//! one — the merge request number to update: the agent chooses the
//! directory, and the runner starts the gitlab-mr session's MCP
//! servers in that directory only once the workflow begins.
//!
//! The tool is an MCP task (SEP-2663): clients that declare the tasks
//! extension capability receive a task handle immediately and poll
//! `tasks/get` for the verdict, so the coding session is not blocked
//! while the gitlab-mr session runs. Clients without task support fall
//! back to a blocking tool call with the same verdict semantics.
//!
//! Cancelling the task — `tasks/cancel` — signals the runner, which
//! aborts the gitlab-mr workflow it started for the request.
//!
//! Several gitlab-mr workflows can be in flight at once, even for the
//! same directory: the tool never rejects a request for being a
//! second one.
//!
//! The server attaches to the main session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use std::future::{self, Future};

use rmcp::handler::server::tool::ToolRouter;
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
pub const SERVER_NAME: &str = "gitlab-mr-open-tools";

/// The entry tool of the gitlab-mr workflow.
pub const GITLAB_MR_ENTRY_TOOL: &str = "open_gitlab_mr";

/// The continuation tool of the gitlab-mr workflow: continues a
/// stopped gitlab-mr — one whose blocking entry call died — with a
/// bare prompt, offered to the clients the tasks capability leaves
/// behind.
pub const GITLAB_MR_CONTINUE_TOOL: &str = "gitlab_mr_continue";

/// The gitlab-mr entry request, reported to the workflow runner.
///
/// The tool resolves the request once the runner sends back its
/// verdict through [`GitlabMrRequest::verdict`]: as a completed task
/// result for task-capable clients, otherwise as the tool call's
/// result.
#[derive(Debug)]
pub struct GitlabMrRequest {
    /// The directory the gitlab-mr session runs in: chosen by the
    /// agent.
    pub directory: String,
    /// One-line summary of the change.
    pub tldr: String,
    /// The problem or motivation: why this change is needed.
    pub why: String,
    /// What changed or should change, in prose — not a diff or file
    /// list.
    pub what: String,
    /// How the change was tested, in prose — the scenarios that
    /// prove the change works.
    pub tests: String,
    /// The breaking changes, or an explicit none-statement with a
    /// one-sentence justification, in prose.
    pub breaking_changes: String,
    /// The merge request to update, when the caller names one: absent
    /// means a merge request is created for the current branch.
    pub number: Option<u64>,
    /// The runner's reply channel for this request.
    pub verdict: oneshot::Sender<GitlabMrVerdict>,
    /// Fires once the task-capable client cancelled the entry task:
    /// the runner aborts the workflow it started for this request.
    /// The channel closes without a signal when the tool call ends
    /// any other way.
    pub cancelled: oneshot::Receiver<()>,
    /// Whether the calling client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the runner stops such
    /// a workflow instead of abandoning it, and the next entry call
    /// resumes it with a new prompt.
    pub task_capable: bool,
    /// Whether the request continues a stopped workflow instead of
    /// starting one: the continuation tool carries no entry data, and
    /// the runner prompts the stopped workflow's session bare.
    pub continuation: bool,
}

impl GitlabMrRequest {
    /// The entry tool's arguments as the calling agent sent them: the
    /// fingerprint the runner binds the tool call's lifecycle with,
    /// so a call that ends without its task — interrupted, failed —
    /// abandons the workflow it started. A continuation call carries
    /// no entry data: its fingerprint is the empty object.
    #[must_use]
    pub fn input(&self) -> serde_json::Value {
        if self.continuation {
            return serde_json::Value::Object(serde_json::Map::new());
        }
        serde_json::to_value(wire::GitlabMrParams {
            cwd: self.directory.clone(),
            tldr: self.tldr.clone(),
            why: self.why.clone(),
            what: self.what.clone(),
            tests: self.tests.clone(),
            breaking_changes: self.breaking_changes.clone(),
            number: self.number,
        })
        .expect("the entry arguments serialize")
    }
}

/// How the runner settles a gitlab-mr request.
///
/// The entry verdicts are sent while the request is still being
/// processed; [`GitlabMrVerdict::Opened`] and
/// [`GitlabMrVerdict::Aborted`] arrive only once the gitlab-mr
/// workflow has reached its finite state. A merge request that could
/// not be opened or updated is an error at the entry tool, like an
/// abort: the reason travels in `reason`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GitlabMrVerdict {
    /// The gitlab-mr workflow completed: the merge request was opened
    /// or updated, and the report names its number and URL — for an
    /// update, the number and what was changed.
    Opened { report: String },
    /// The merge request could not be opened or updated — the reason
    /// is the failure.
    Aborted { reason: String },
    /// The request was ignored without error.
    Ignored { reason: String },
    /// The request was rejected, e.g. the directory is not usable.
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

    #[derive(Debug, Default, Deserialize, Serialize, JsonSchema)]
    pub(crate) struct GitlabMrParams {
        /// The directory the gitlab-mr session runs in. Relative
        /// paths resolve against the session directory; the runner
        /// rejects directories that do not exist.
        pub(crate) cwd: String,
        /// One-line summary of the change.
        pub(crate) tldr: String,
        /// The problem or motivation: why this change is needed.
        pub(crate) why: String,
        /// What changed or should change, in prose — not a diff or
        /// file list.
        pub(crate) what: String,
        /// How the change was tested, in prose — the scenarios that
        /// prove the change works.
        pub(crate) tests: String,
        /// The breaking changes, or an explicit none-statement with
        /// a one-sentence justification, in prose.
        pub(crate) breaking_changes: String,
        /// The merge request to update; absent means a merge request
        /// is created for the current branch.
        pub(crate) number: Option<u64>,
    }
}
use wire::GitlabMrParams;

/// The server exposing the gitlab-mr entry tool.
#[derive(Clone)]
pub struct GitlabMrOpenServer {
    events: mpsc::Sender<GitlabMrRequest>,
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GitlabMrOpenServer {
    /// Creates the server, reporting entry requests to `events`.
    #[must_use]
    pub fn new(events: mpsc::Sender<GitlabMrRequest>) -> Self {
        Self {
            events,
            tasks: TaskManager::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Reports `params` to the workflow runner and resolves with the
    /// runner's verdict, or with [`TaskExit`] when the wait is
    /// cancelled. The verdict arrives only once the gitlab-mr
    /// workflow has reached its finite state, so the wait lasts as
    /// long as the gitlab-mr session runs.
    async fn await_verdict(
        events: &mpsc::Sender<GitlabMrRequest>,
        params: GitlabMrParams,
        task_capable: bool,
        continuation: bool,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<CallToolResult, TaskExit> {
        tracing::info!(cwd = %params.cwd, task_capable, continuation, "gitlab-mr workflow requested");
        let (verdict_tx, verdict_rx) = oneshot::channel();
        let (cancelled_tx, cancelled_rx) = oneshot::channel();
        if events
            .send(GitlabMrRequest {
                directory: params.cwd,
                tldr: params.tldr,
                why: params.why,
                what: params.what,
                tests: params.tests,
                breaking_changes: params.breaking_changes,
                number: params.number,
                verdict: verdict_tx,
                cancelled: cancelled_rx,
                task_capable,
                continuation,
            })
            .await
            .is_err()
        {
            return Err(McpError::internal_error("the workflow runner is gone", None).into());
        }

        let verdict = tokio::select! {
            _ = cancelled => {
                // The task-capable client cancelled the entry task:
                // the runner aborts the workflow it started for this
                // request. The sender stays alive until the select
                // ends, so the signal reaches the runner even when it
                // has already dropped the receiver.
                let _ = cancelled_tx.send(());
                return Err(TaskExit::Cancelled);
            }
            verdict = verdict_rx => match verdict {
                Ok(verdict) => verdict,
                Err(_) => {
                    return Err(McpError::internal_error(
                        "the workflow runner closed the gitlab-mr request without a verdict",
                        None,
                    )
                    .into());
                }
            },
        };

        match verdict {
            GitlabMrVerdict::Opened { report } => {
                Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                    "gitlab-mr workflow completed: {report}"
                ))]))
            }
            GitlabMrVerdict::Aborted { reason } => {
                // The error travels as result content, which the agent
                // does not surface — warn, so the abort stays
                // diagnosable from the log.
                tracing::warn!(reason, "the gitlab-mr workflow aborted");
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "gitlab-mr workflow aborted: {reason}"
                ))]))
            }
            GitlabMrVerdict::Ignored { reason } => {
                tracing::warn!(reason, "the gitlab-mr session's request was ignored");
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "gitlab-mr session not started, the request was ignored: {reason}"
                ))]))
            }
            GitlabMrVerdict::Rejected { reason } => {
                tracing::warn!(reason, "the gitlab-mr session's request failed");
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "gitlab-mr session request failed: {reason}"
                ))]))
            }
        }
    }

    /// Spawns the entry request as an MCP task (SEP-2663) and returns
    /// its seed task state for a `CreateTaskResult`.
    fn spawn_entry_task(&self, params: GitlabMrParams, task_capable: bool) -> Task {
        let events = self.events.clone();
        self.tasks.spawn(
            TaskOptions::new().with_status_message("waiting for the gitlab-mr workflow to finish"),
            move |ctx| {
                Box::pin(async move {
                    Self::await_verdict(&events, params, task_capable, false, ctx.cancelled()).await
                }) as TaskFuture
            },
        )
    }
}

/// Validates the entry parameters beyond the schema: the combination
/// the JSON schema cannot express.
fn validate_params(params: &GitlabMrParams) -> Result<(), McpError> {
    if params.number == Some(0) {
        return Err(McpError::invalid_params(
            "`number` must be a positive merge request number",
            None,
        ));
    }
    Ok(())
}

#[tool_router]
impl GitlabMrOpenServer {
    #[tool(
        description = "Opens a draft GitLab merge request for the current branch, or updates an existing one when a number is given, in a dedicated session that reads the directory read-only and acts on the remote GitLab host via the glab CLI. Give cwd as the directory the change lives in, and the change in five prose sections: tldr as the one-line summary, why as the problem or motivation, what as what changed or should change, in prose, not a diff or file list, tests as how the change was tested, in prose, and breaking_changes as the breaking changes or an explicit none-statement with a one-sentence justification. Give number to update that existing merge request instead of creating one; the session composes the merge request's title and description itself from the five sections. The call stays pending until the gitlab-mr workflow has finished: success resolves with a report naming the merge request's number and URL, failures come back as this call's error. Several gitlab-mr workflows can run at once. Clients that declare the tasks extension capability receive a task handle and poll tasks/get for the outcome instead of blocking this call.",
        annotations(
            title = "Open GitLab Merge Request",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn open_gitlab_mr(
        &self,
        Parameters(params): Parameters<GitlabMrParams>,
    ) -> Result<CallToolResult, McpError> {
        validate_params(&params)?;
        Self::await_verdict(&self.events, params, false, false, future::pending())
            .await
            .map_err(|exit| match exit {
                TaskExit::Error(error) => error,
                TaskExit::Cancelled => {
                    McpError::internal_error("the gitlab-mr request was cancelled", None)
                }
            })
    }

    #[tool(
        description = "Continues the gitlab-mr workflow that stopped when its blocking entry call was given up on - a tool-call timeout, most commonly. The gitlab-mr session continues where it stopped, prompted bare; the stopped gitlab-mr to continue is the oldest one in flight. The call stays pending until the gitlab-mr workflow has finished: it resolves with the workflow's outcome, so the report is available once it succeeds. Errors when no stopped gitlab-mr workflow is in flight; start one with `open_gitlab_mr`.",
        annotations(
            title = "Continue GitLab MR",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn gitlab_mr_continue(&self) -> Result<CallToolResult, McpError> {
        Self::await_verdict(
            &self.events,
            GitlabMrParams::default(),
            false,
            true,
            future::pending(),
        )
        .await
        .map_err(|exit| match exit {
            TaskExit::Error(error) => error,
            TaskExit::Cancelled => {
                McpError::internal_error("the gitlab-mr request was cancelled", None)
            }
        })
    }
}

impl GitlabMrOpenServer {
    /// Materializes the entry tool as a task for task-capable clients.
    ///
    /// SEP-2663: the server decides per-request whether to materialize
    /// a task, but MUST NOT return one unless the request declared the
    /// tasks extension capability. A workflow switch like the
    /// gitlab-mr hands control to a separate gitlab-mr session, so the
    /// coding session must not block on the runner's verdict.
    fn materialize_task(
        &self,
        request: &CallToolRequestParams,
        task_capable: bool,
    ) -> Result<Option<Task>, McpError> {
        if request.name.as_ref() != GITLAB_MR_ENTRY_TOOL {
            return Ok(None);
        }
        Ok(Some(self.spawn_entry_task(
            self.entry_params(request)?,
            task_capable,
        )))
    }

    /// The tools the server advertises: the continuation tool only
    /// for the clients the tasks capability leaves behind — a
    /// task-capable client's workflow never stops for a dead call, so
    /// it has nothing to continue.
    fn advertised_tools(&self, task_capable: bool) -> ListToolsResult {
        let tools: Vec<_> = self
            .tool_router
            .list_all()
            .into_iter()
            .filter(|tool| !task_capable || tool.name.as_ref() != GITLAB_MR_CONTINUE_TOOL)
            .collect();
        ListToolsResult::with_all_items(tools)
    }

    /// The entry tool's parameters, parsed from the request and
    /// validated beyond the schema.
    fn entry_params(&self, request: &CallToolRequestParams) -> Result<GitlabMrParams, McpError> {
        if request.name.as_ref() != GITLAB_MR_ENTRY_TOOL {
            return Err(McpError::invalid_params(
                format!("the server serves only the `{GITLAB_MR_ENTRY_TOOL}` tool"),
                None,
            ));
        }
        let params: GitlabMrParams = serde_json::from_value(serde_json::Value::Object(
            request.arguments.clone().unwrap_or_default(),
        ))
        .map_err(|err| McpError::invalid_params(err.to_string(), None))?;
        validate_params(&params)?;
        Ok(params)
    }

    /// Awaits the verdict with `cancelled` as the call's cancellation:
    /// the seam the tests drive the cancellation through, since a
    /// `RequestContext` cannot be built outside the service loop.
    async fn call_tool_with(
        events: &mpsc::Sender<GitlabMrRequest>,
        params: GitlabMrParams,
        task_capable: bool,
        continuation: bool,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<CallToolResponse, McpError> {
        Self::await_verdict(events, params, task_capable, continuation, cancelled)
            .await
            .map_err(|exit| match exit {
                TaskExit::Error(error) => error,
                TaskExit::Cancelled => {
                    McpError::internal_error("the gitlab-mr request was cancelled", None)
                }
            })
            .map(Into::into)
    }
}

impl ServerHandler for GitlabMrOpenServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new(
                "kid-agentic-coding-gitlab-mr-open",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("GitLab MR Open"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let task_capable = context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks());
        if request.name.as_ref() == GITLAB_MR_CONTINUE_TOOL {
            // The continuation tool never materializes a task: only a
            // client without the tasks capability has a workflow to
            // continue, and the workflow stopped exactly because such
            // a client's blocking call died. The call is blocking
            // either way.
            return Self::call_tool_with(
                &self.events,
                GitlabMrParams::default(),
                task_capable,
                true,
                context.ct.cancelled(),
            )
            .await;
        }

        if task_capable && let Some(task) = self.materialize_task(&request, task_capable)? {
            return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
        }
        // The blocking fallback dispatches directly, not through the
        // router: the request's cancellation token is the cancellation
        // a non-task client can send — an agent giving up on the call
        // cancels it (notifications/cancelled), and the runner learns
        // of the dead call just as a tasks/cancel reports it.
        Self::call_tool_with(
            &self.events,
            self.entry_params(&request)?,
            task_capable,
            false,
            context.ct.cancelled(),
        )
        .await
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(self.advertised_tools(
            context
                .client_capabilities()
                .is_some_and(|caps| caps.supports_tasks()),
        ))
    }

    fn get_task(
        &self,
        request: GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<GetTaskResult, McpError>> + MaybeSendFuture + '_ {
        future::ready(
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
        future::ready(
            self.tasks
                .update_task(&request.task_id, request.input_responses),
        )
    }

    fn cancel_task(
        &self,
        request: CancelTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<(), McpError>> + MaybeSendFuture + '_ {
        future::ready(self.tasks.cancel_task(&request.task_id))
    }
}

/// Serves the entry tool over Streamable HTTP on an ephemeral loopback
/// port.
pub async fn serve(events: mpsc::Sender<GitlabMrRequest>) -> anyhow::Result<RunningServer> {
    http::serve(GitlabMrOpenServer::new(events)).await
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

    fn params() -> GitlabMrParams {
        GitlabMrParams {
            cwd: "/repo".to_owned(),
            tldr: "Rename the parser module to parse.".to_owned(),
            why: "The module's name no longer matches its contents.".to_owned(),
            what: "parser.rs became parse.rs, and its callers follow.".to_owned(),
            tests: "The crate's test suite passes against the renamed module.".to_owned(),
            breaking_changes: "None: the rename is internal, and the public API is unchanged."
                .to_owned(),
            number: None,
        }
    }

    fn server() -> (GitlabMrOpenServer, mpsc::Receiver<GitlabMrRequest>) {
        let (events, receiver) = mpsc::channel::<GitlabMrRequest>(1);
        (GitlabMrOpenServer::new(events), receiver)
    }

    #[tokio::test]
    async fn open_gitlab_mr_reports_the_request_and_awaits_the_verdict() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.open_gitlab_mr(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        let expected = params();
        assert_eq!(request.directory, expected.cwd);
        assert_eq!(request.what, expected.what);
        assert_eq!(request.tldr, expected.tldr);
        assert_eq!(request.why, expected.why);
        assert_eq!(request.tests, expected.tests);
        assert_eq!(request.breaking_changes, expected.breaking_changes);
        assert_eq!(request.number, expected.number);
        // The direct tool call is the blocking fallback's shape: no
        // task capability reported.
        assert!(!request.task_capable);

        request
            .verdict
            .send(GitlabMrVerdict::Opened {
                report:
                    "Merge request !7 opened: https://gitlab.example.com/group/project/-/merge_requests/7"
                        .to_owned(),
            })
            .expect("the runner is still listening");
        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the opened verdict succeeds");
        assert_eq!(result.is_error, Some(false));
        assert!(result_text(&result).contains("gitlab-mr workflow completed"));
        assert!(result_text(&result).contains("Merge request !7 opened"));
    }

    #[tokio::test]
    async fn gitlab_mr_continue_reports_a_continuation_and_awaits_the_verdict() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.gitlab_mr_continue().await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        assert!(request.continuation);
        assert!(!request.task_capable);
        // The continuation carries no entry data: its fingerprint is
        // the empty object.
        assert_eq!(
            request.input(),
            serde_json::Value::Object(serde_json::Map::new())
        );

        request
            .verdict
            .send(GitlabMrVerdict::Opened {
                report: "Merge request !7 updated: the description now names the callers."
                    .to_owned(),
            })
            .expect("the runner is still listening");
        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the continued verdict succeeds");
        assert_eq!(result.is_error, Some(false));
        assert!(result_text(&result).contains("gitlab-mr workflow completed"));
    }

    #[test]
    fn the_continuation_tool_is_advertised_only_without_the_tasks_capability() {
        let (server, _receiver) = server();

        let capable = server.advertised_tools(true);
        let names: Vec<String> = capable
            .tools
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();
        assert!(names.contains(&GITLAB_MR_ENTRY_TOOL.to_owned()));
        assert!(!names.contains(&GITLAB_MR_CONTINUE_TOOL.to_owned()));

        let incapable = server.advertised_tools(false);
        let names: Vec<String> = incapable
            .tools
            .iter()
            .map(|tool| tool.name.to_string())
            .collect();
        assert!(names.contains(&GITLAB_MR_ENTRY_TOOL.to_owned()));
        assert!(names.contains(&GITLAB_MR_CONTINUE_TOOL.to_owned()));
    }

    #[tokio::test]
    async fn open_gitlab_mr_maps_a_rejected_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.open_gitlab_mr(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(GitlabMrVerdict::Rejected {
                reason: "the directory does not exist".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("the directory does not exist"));
    }

    #[tokio::test]
    async fn open_gitlab_mr_maps_an_aborted_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.open_gitlab_mr(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(GitlabMrVerdict::Aborted {
                reason: "glab is not installed".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("gitlab-mr workflow aborted"));
        assert!(result_text(&result).contains("glab is not installed"));
    }

    #[tokio::test]
    async fn open_gitlab_mr_maps_an_ignored_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.open_gitlab_mr(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(GitlabMrVerdict::Ignored {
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

    #[tokio::test]
    async fn cancelling_the_entry_task_signals_the_runner() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params(), true);
        let request = receiver.recv().await.expect("the request arrives");
        server
            .tasks
            .cancel_task(&task.task_id)
            .expect("the task is tracked");

        tokio::time::timeout(Duration::from_secs(1), request.cancelled)
            .await
            .expect("the cancellation reaches the runner in time")
            .expect("the signal is the cancel, not a dropped channel");
    }

    #[tokio::test]
    async fn a_cancelled_call_signals_the_runner() {
        let (server, mut receiver) = server();
        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();

        let call = tokio::spawn({
            let server = server.clone();
            async move {
                GitlabMrOpenServer::call_tool_with(&server.events, params(), false, false, async {
                    let _ = cancel_rx.await;
                })
                .await
            }
        });

        let request = receiver.recv().await.expect("the request arrives");
        let _ = cancel_tx.send(());
        tokio::time::timeout(Duration::from_secs(1), request.cancelled)
            .await
            .expect("the cancellation reaches the runner in time")
            .expect("the signal is the cancel, not a dropped channel");
        let response = call.await.expect("the tool call finishes");
        assert!(response.is_err(), "the cancelled call fails");
    }

    async fn task_state(server: &GitlabMrOpenServer, task: &Task) -> rmcp::model::DetailedTask {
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

        let task = server.spawn_entry_task(params(), true);
        let request = receiver.recv().await.expect("the request arrives");
        // The task path reports the task capability the call declared.
        assert!(request.task_capable);
        // No verdict yet: the gitlab-mr workflow is still running, so
        // the task must not be in a terminal state.
        let state = server
            .tasks
            .get_task(&task.task_id)
            .expect("the task is tracked");
        assert!(!state.status().is_terminal());

        request
            .verdict
            .send(GitlabMrVerdict::Opened {
                report:
                    "Merge request !7 opened: https://gitlab.example.com/group/project/-/merge_requests/7"
                        .to_owned(),
            })
            .expect("the runner is still listening");

        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());
        let rmcp::model::TaskPayload::Completed { result } = detailed.payload else {
            panic!("expected a completed payload, got {:?}", detailed.payload);
        };
        let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
            .expect("the task result parses");
        assert!(result_text(&result).contains("gitlab-mr workflow completed"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_an_aborted_verdict() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params(), true);
        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(GitlabMrVerdict::Aborted {
                reason: "glab is not installed".to_owned(),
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
        assert!(result_text(&result).contains("glab is not installed"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_the_runner_gone() {
        let (events, receiver) = mpsc::channel::<GitlabMrRequest>(1);
        let server = GitlabMrOpenServer::new(events);
        drop(receiver);

        let task = server.spawn_entry_task(params(), true);
        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Failed, detailed.status());
    }

    #[tokio::test]
    async fn materialize_task_rejects_malformed_arguments() {
        let (server, _receiver) = server();
        let request = CallToolRequestParams::new(GITLAB_MR_ENTRY_TOOL).with_arguments(
            wire_without(&["what"])
                .as_object()
                .expect("an object")
                .clone(),
        );
        let error = server
            .materialize_task(&request, true)
            .expect_err("missing fields are rejected");
        assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }

    #[tokio::test]
    async fn materialize_task_rejects_a_zero_number() {
        let (server, _receiver) = server();
        let mut value = valid_wire();
        value["number"] = serde_json::Value::from(0);
        let request = CallToolRequestParams::new(GITLAB_MR_ENTRY_TOOL)
            .with_arguments(value.as_object().expect("an object").clone());
        let error = server
            .materialize_task(&request, true)
            .expect_err("a zero number is rejected");
        assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        assert!(error.to_string().contains("positive merge request number"));
    }

    #[test]
    fn gitlab_mr_params_require_cwd_tldr_why_what_tests_and_breaking_changes() {
        let missing_cwd = serde_json::from_value::<GitlabMrParams>(wire_without(&["cwd"]))
            .expect_err("cwd is required");
        assert!(missing_cwd.to_string().contains("cwd"));

        let missing_tldr = serde_json::from_value::<GitlabMrParams>(wire_without(&["tldr"]))
            .expect_err("tldr is required");
        assert!(missing_tldr.to_string().contains("tldr"));

        let missing_why = serde_json::from_value::<GitlabMrParams>(wire_without(&["why"]))
            .expect_err("why is required");
        assert!(missing_why.to_string().contains("why"));

        let missing_what = serde_json::from_value::<GitlabMrParams>(wire_without(&["what"]))
            .expect_err("what is required");
        assert!(missing_what.to_string().contains("what"));

        let missing_tests = serde_json::from_value::<GitlabMrParams>(wire_without(&["tests"]))
            .expect_err("tests is required");
        assert!(missing_tests.to_string().contains("tests"));

        let missing_breaking_changes =
            serde_json::from_value::<GitlabMrParams>(wire_without(&["breaking_changes"]))
                .expect_err("breaking_changes is required");
        assert!(
            missing_breaking_changes
                .to_string()
                .contains("breaking_changes")
        );

        let params = serde_json::from_value::<GitlabMrParams>(wire_without(&[]))
            .expect("all fields present");
        assert_eq!(params.cwd, "/repo");
        assert_eq!(
            params.what,
            "parser.rs became parse.rs, and its callers follow."
        );
        assert_eq!(params.number, None);
    }

    /// A full params struct, valid on the wire.
    fn valid_params() -> GitlabMrParams {
        params()
    }

    /// The wire object the typed params serialize to.
    fn valid_wire() -> serde_json::Value {
        serde_json::to_value(valid_params()).expect("params serialize")
    }

    /// The wire object the typed params serialize to, with `fields`
    /// removed: the missing-field rejections run against exactly the
    /// serialization the typed struct produces, so a misspelled or
    /// renamed key cannot drift between struct and test JSON. Removing
    /// an unknown field would leave the object complete and the
    /// rejection assertion would fail loudly.
    fn wire_without(fields: &[&str]) -> serde_json::Value {
        let mut value = valid_wire();
        let object = value.as_object_mut().expect("the wire format is an object");
        for field in fields {
            assert!(object.remove(*field).is_some(), "field {field} exists");
        }
        value
    }
}
