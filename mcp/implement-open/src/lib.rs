//! The implement entry point as its own MCP library: the
//! `implement_task` tool.
//!
//! The tool reports each request to the workflow runner over the
//! [`tokio::sync::mpsc`] channel the caller supplies and waits for the
//! runner's [`ImplementVerdict`], which arrives only once the implement
//! workflow has reached its finite state: the tool stays pending for
//! the whole implement session and resolves with the workflow's
//! outcome, so the calling agent never proceeds before it has the
//! summary — or the abort reason. The request carries the directory
//! the implement session runs in: the agent chooses the directory, and
//! the runner starts the implement session's MCP servers in that
//! directory only once the workflow begins.
//!
//! The tool is an MCP task (SEP-2663): clients that declare the tasks
//! extension capability receive a task handle immediately and poll
//! `tasks/get` for the verdict, so the coding session is not blocked
//! while the implement session runs. Clients without task support fall
//! back to a blocking tool call with the same verdict semantics.
//!
//! Several implement workflows can be in flight at once, even for the
//! same directory: the tool never rejects a request for being a
//! second one.
//!
//! The server attaches to the main session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use std::future::{self, Future};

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
pub const SERVER_NAME: &str = "implement-open-tools";

/// The entry tool of the implement workflow.
pub const IMPLEMENT_TOOL: &str = "implement_task";

/// The implement entry request, reported to the workflow runner.
///
/// The tool resolves the request once the runner sends back its
/// verdict through [`ImplementRequest::verdict`]: as a completed task
/// result for task-capable clients, otherwise as the tool call's
/// result.
#[derive(Debug)]
pub struct ImplementRequest {
    /// The directory the implement session runs in: chosen by the agent.
    pub directory: String,
    /// The task the implement session carries out.
    pub task: String,
    /// The runner's reply channel for this request.
    pub verdict: oneshot::Sender<ImplementVerdict>,
}

/// How the runner settles an implement request.
///
/// The entry verdicts are sent while the request is still being
/// processed; [`ImplementVerdict::Implemented`] arrives only once the
/// implement workflow has reached its finite state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImplementVerdict {
    /// The implement workflow completed: the summary is what changed.
    Implemented { summary: String },
    /// The implement agent aborted the workflow with an error.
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

    #[derive(Debug, Deserialize, Serialize, JsonSchema)]
    pub(crate) struct ImplementTaskParams {
        /// The directory the implement session runs in. Relative paths
        /// resolve against the session directory; the runner rejects
        /// directories that do not exist.
        pub(crate) cwd: String,
        /// The task the implement session carries out: the change to
        /// make in the directory, in prose — not a diff or file list.
        pub(crate) task: String,
    }
}
use wire::ImplementTaskParams;

/// The server exposing the implement entry tool.
#[derive(Clone)]
pub struct ImplementOpenServer {
    events: mpsc::Sender<ImplementRequest>,
    tasks: TaskManager,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl ImplementOpenServer {
    /// Creates the server, reporting entry requests to `events`.
    #[must_use]
    pub fn new(events: mpsc::Sender<ImplementRequest>) -> Self {
        Self {
            events,
            tasks: TaskManager::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Reports `params` to the workflow runner and resolves with the
    /// runner's verdict, or with [`TaskExit`] when the wait is
    /// cancelled. The verdict arrives only once the implement workflow
    /// has reached its finite state, so the wait lasts as long as the
    /// implement session runs.
    async fn await_verdict(
        events: &mpsc::Sender<ImplementRequest>,
        params: ImplementTaskParams,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<CallToolResult, TaskExit> {
        tracing::info!(cwd = %params.cwd, task = %params.task, "implement workflow requested");
        let (verdict_tx, verdict_rx) = oneshot::channel();
        if events
            .send(ImplementRequest {
                directory: params.cwd,
                task: params.task,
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
                        "the workflow runner closed the implement request without a verdict",
                        None,
                    )
                    .into());
                }
            },
        };

        match verdict {
            ImplementVerdict::Implemented { summary } => {
                Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                    "implement workflow completed: {summary}"
                ))]))
            }
            ImplementVerdict::Aborted { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "implement workflow aborted: {reason}"
                ))]))
            }
            ImplementVerdict::Ignored { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "implement session not started, the request was ignored: {reason}"
                ))]))
            }
            ImplementVerdict::Rejected { reason } => {
                Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                    "implement session request failed: {reason}"
                ))]))
            }
        }
    }

    /// Spawns the entry request as an MCP task (SEP-2663) and returns
    /// its seed task state for a `CreateTaskResult`.
    fn spawn_entry_task(&self, params: ImplementTaskParams) -> Task {
        let events = self.events.clone();
        self.tasks.spawn(
            TaskOptions::new().with_status_message("waiting for the implement workflow to finish"),
            move |ctx| {
                Box::pin(async move { Self::await_verdict(&events, params, ctx.cancelled()).await })
                    as TaskFuture
            },
        )
    }
}

#[tool_router]
impl ImplementOpenServer {
    #[tool(
        description = "Implements a change in a dedicated write session and returns a summary of what changed. Give cwd as the directory to work in, and task as the change to make, in prose - not a diff or file list. The call stays pending until the implement workflow has finished: it resolves with the workflow's outcome, so the summary is available once it succeeds. Several implements can run at once. Clients that declare the tasks extension capability receive a task handle and poll tasks/get for the outcome instead of blocking this call.",
        annotations(
            title = "Implement Task",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn implement_task(
        &self,
        Parameters(params): Parameters<ImplementTaskParams>,
    ) -> Result<CallToolResult, McpError> {
        Self::await_verdict(&self.events, params, future::pending())
            .await
            .map_err(|exit| match exit {
                TaskExit::Error(error) => error,
                TaskExit::Cancelled => {
                    McpError::internal_error("the implement request was cancelled", None)
                }
            })
    }
}

impl ImplementOpenServer {
    /// Materializes the entry tool as a task for task-capable clients.
    ///
    /// SEP-2663: the server decides per-request whether to materialize
    /// a task, but MUST NOT return one unless the request declared the
    /// tasks extension capability. A workflow switch like implement
    /// hands control to a separate implement session, so the coding
    /// session must not block on the runner's verdict.
    fn materialize_task(&self, request: &CallToolRequestParams) -> Result<Option<Task>, McpError> {
        if request.name.as_ref() != IMPLEMENT_TOOL {
            return Ok(None);
        }
        let params: ImplementTaskParams = serde_json::from_value(serde_json::Value::Object(
            request.arguments.clone().unwrap_or_default(),
        ))
        .map_err(|err| McpError::invalid_params(err.to_string(), None))?;
        Ok(Some(self.spawn_entry_task(params)))
    }
}

impl ServerHandler for ImplementOpenServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tasks()
                .build(),
        )
        .with_server_info(
            Implementation::new(
                "kid-agentic-coding-implement-open",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("Implement Open"),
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
pub async fn serve(events: mpsc::Sender<ImplementRequest>) -> anyhow::Result<RunningServer> {
    http::serve(ImplementOpenServer::new(events)).await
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

    fn params() -> ImplementTaskParams {
        ImplementTaskParams {
            cwd: "/repo".to_owned(),
            task: "Rename the parser module to parse.".to_owned(),
        }
    }

    fn server() -> (ImplementOpenServer, mpsc::Receiver<ImplementRequest>) {
        let (events, receiver) = mpsc::channel::<ImplementRequest>(1);
        (ImplementOpenServer::new(events), receiver)
    }

    #[tokio::test]
    async fn implement_task_reports_the_request_and_awaits_the_verdict() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.implement_task(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        let expected = params();
        assert_eq!(request.directory, expected.cwd);
        assert_eq!(request.task, expected.task);

        request
            .verdict
            .send(ImplementVerdict::Implemented {
                summary: "parser.rs became parse.rs.".to_owned(),
            })
            .expect("the runner is still listening");
        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the implemented verdict succeeds");
        assert_eq!(result.is_error, Some(false));
        assert!(result_text(&result).contains("implement workflow completed"));
        assert!(result_text(&result).contains("parser.rs became parse.rs."));
    }

    #[tokio::test]
    async fn implement_task_maps_a_rejected_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.implement_task(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(ImplementVerdict::Rejected {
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
    async fn implement_task_maps_an_aborted_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.implement_task(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(ImplementVerdict::Aborted {
                reason: "the task conflicts with the existing module layout".to_owned(),
            })
            .expect("the runner is still listening");

        let result = call
            .await
            .expect("the tool call finishes")
            .expect("the tool call itself succeeds");
        assert_eq!(result.is_error, Some(true));
        assert!(result_text(&result).contains("implement workflow aborted"));
        assert!(result_text(&result).contains("the task conflicts"));
    }

    #[tokio::test]
    async fn implement_task_maps_an_ignored_verdict_to_a_tool_error() {
        let (server, mut receiver) = server();

        let call = tokio::spawn({
            let server = server.clone();
            async move { server.implement_task(Parameters(params())).await }
        });

        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(ImplementVerdict::Ignored {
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

    async fn task_state(server: &ImplementOpenServer, task: &Task) -> rmcp::model::DetailedTask {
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
        // No verdict yet: the implement workflow is still running, so
        // the task must not be in a terminal state.
        let state = server
            .tasks
            .get_task(&task.task_id)
            .expect("the task is tracked");
        assert!(!state.status().is_terminal());

        request
            .verdict
            .send(ImplementVerdict::Implemented {
                summary: "parser.rs became parse.rs.".to_owned(),
            })
            .expect("the runner is still listening");

        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Completed, detailed.status());
        let rmcp::model::TaskPayload::Completed { result } = detailed.payload else {
            panic!("expected a completed payload, got {:?}", detailed.payload);
        };
        let result: CallToolResult = serde_json::from_value(serde_json::Value::Object(result))
            .expect("the task result parses");
        assert!(result_text(&result).contains("implement workflow completed"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_an_aborted_verdict() {
        let (server, mut receiver) = server();

        let task = server.spawn_entry_task(params());
        let request = receiver.recv().await.expect("the request arrives");
        request
            .verdict
            .send(ImplementVerdict::Aborted {
                reason: "the directory does not exist".to_owned(),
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
        assert!(result_text(&result).contains("the directory does not exist"));
    }

    #[tokio::test]
    async fn entry_as_task_fails_with_the_runner_gone() {
        let (events, receiver) = mpsc::channel::<ImplementRequest>(1);
        let server = ImplementOpenServer::new(events);
        drop(receiver);

        let task = server.spawn_entry_task(params());
        let detailed = task_state(&server, &task).await;
        assert_eq!(rmcp::model::TaskStatus::Failed, detailed.status());
    }

    #[tokio::test]
    async fn materialize_task_rejects_malformed_arguments() {
        let (server, _receiver) = server();
        let request = CallToolRequestParams::new(IMPLEMENT_TOOL).with_arguments(
            wire_without(&["task"])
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
    fn implement_task_params_require_cwd_and_task() {
        let missing_cwd = serde_json::from_value::<ImplementTaskParams>(wire_without(&["cwd"]))
            .expect_err("cwd is required");
        assert!(missing_cwd.to_string().contains("cwd"));

        let missing_task = serde_json::from_value::<ImplementTaskParams>(wire_without(&["task"]))
            .expect_err("task is required");
        assert!(missing_task.to_string().contains("task"));

        let params = serde_json::from_value::<ImplementTaskParams>(wire_without(&[]))
            .expect("all fields present");
        assert_eq!(params.cwd, "/repo");
        assert_eq!(params.task, "Rename the parser module to parse.");
    }

    /// A full params struct, valid on the wire.
    fn valid_params() -> ImplementTaskParams {
        ImplementTaskParams {
            cwd: "/repo".into(),
            task: "Rename the parser module to parse.".into(),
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
