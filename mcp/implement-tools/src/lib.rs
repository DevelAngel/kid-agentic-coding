//! The implement session's own tools as their own MCP library: the
//! implement summary and the implement abort.
//!
//! The server is bound to the directory the caller validated: the
//! tools are pure reports to the workflow runner and touch no files —
//! the implement agent changes the files through its own tools. A
//! successful [`SUMMARY_TOOL`] call is the implement workflow's
//! completion fact, and its summary text is the result the caller
//! receives; an [`ABORT_TOOL`] call is its abort fact, so the server
//! reports every tool's outcome over the [`tokio::sync::mpsc`] channel
//! the caller supplies — the runner observes it in-process, by wire
//! name, without depending on the agent's ACP tool announcements.
//!
//! Several implement workflows can be in flight at once, even for the
//! same directory: each server carries the unique `id` the runner
//! assigned to its task, by which the runner routes the fact.
//!
//! The server attaches to an implement session. [`serve`] starts it
//! over Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use paths::Directory;
use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_handler, tool_router};
use tokio::sync::mpsc;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "implement-session-tools";

/// The tool whose success completes the implement workflow.
pub const SUMMARY_TOOL: &str = "implement_summary";

/// The tool by which the implement agent aborts the implement workflow.
pub const ABORT_TOOL: &str = "implement_abort";

/// A finished implement tool, reported to the workflow runner.
///
/// A successful [`SUMMARY_TOOL`] call is the implement workflow's
/// completion fact, with the agent's summary in `summary`; an
/// [`ABORT_TOOL`] call is its abort fact, with the agent's reason in
/// `abort_reason`.
#[derive(Debug)]
pub struct ToolFinished {
    /// The id the runner assigned to the task: the routing key that
    /// keeps several tasks in the same directory apart.
    pub id: u64,
    /// The directory the task runs in: the server's bound workspace,
    /// for logs and presentation.
    pub workspace: Directory,
    /// The MCP tool name, e.g. `implement_summary`.
    pub tool: String,
    /// Whether the tool call succeeded.
    pub success: bool,
    /// The summary the agent reported, for successful [`SUMMARY_TOOL`]
    /// calls.
    pub summary: Option<String>,
    /// Why the agent aborted the workflow, for [`ABORT_TOOL`] calls.
    pub abort_reason: Option<String>,
}

/// The implement tools server, bound to a validated directory.
#[derive(Clone)]
pub struct ImplementToolsServer {
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl ImplementToolsServer {
    /// Creates the server for `workspace`, reporting tool outcomes to
    /// `events` under the task `id`.
    ///
    /// `workspace` must already be validated; the server never checks
    /// it.
    #[must_use]
    pub fn new(events: mpsc::Sender<ToolFinished>, id: u64, workspace: Directory) -> Self {
        Self {
            events,
            id,
            workspace,
            tool_router: Self::tool_router(),
        }
    }
}

/// Serves the implement tools over Streamable HTTP on an ephemeral
/// loopback port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(ImplementToolsServer::new(events, id, workspace)).await
}

/// The tools' wire parameter types.
///
/// The schemars `JsonSchema` derives build their schemas through
/// `serde_json::json`; that is generated code, not the hand-written
/// payloads the macro ban targets.
#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives in this module build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod wire {
    use super::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct SummaryParams {
        /// The task's summary: prose that names the files and symbols
        /// that changed, not diffs or file contents.
        pub(crate) summary: Summary,
    }

    /// The task's summary: a trimmed, non-empty string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub struct Summary(String);

    impl Summary {
        /// Creates the summary from a non-empty, non-blank string.
        pub fn new(value: &str) -> Result<Self, SummaryError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(SummaryError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The summary text.
        #[must_use]
        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for Summary {
        type Error = SummaryError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not a [`Summary`].
    #[derive(Debug, thiserror::Error)]
    #[error("`summary` must be a non-empty string")]
    pub struct SummaryError;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct AbortParams {
        /// Why the implement workflow is aborted: the error the
        /// implementing agent reports back to the caller.
        pub(crate) reason: AbortReason,
    }

    /// Why the implement workflow was aborted: a trimmed, non-empty
    /// string.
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
use wire::{AbortParams, SummaryParams};

#[tool_router]
impl ImplementToolsServer {
    #[tool(
        description = "Finishes the implement workflow with a summary. Call this once the task is carried out: prose that names the files and symbols that changed - not diffs, not file contents. The success of this call ends the workflow, and the summary is reported to the caller.",
        annotations(
            title = "Implement Summary",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn implement_summary(
        &self,
        Parameters(params): Parameters<SummaryParams>,
    ) -> Result<CallToolResult, McpError> {
        self.report_finished(
            SUMMARY_TOOL,
            true,
            Some(params.summary.as_str().to_owned()),
            None,
        )
        .await;
        Ok(CallToolResult::success(vec![ContentBlock::text(
            "implement workflow completed: the summary is reported to the caller",
        )]))
    }

    #[tool(
        description = "Aborts the implement workflow with an error. Call this only when the task cannot be carried out - for example the directory does not hold what the task assumes, or the change is impossible. The reason is reported to the caller as the workflow's failure.",
        annotations(
            title = "Abort Implement",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn implement_abort(
        &self,
        Parameters(params): Parameters<AbortParams>,
    ) -> Result<CallToolResult, McpError> {
        self.report_finished(
            ABORT_TOOL,
            true,
            None,
            Some(params.reason.as_str().to_owned()),
        )
        .await;
        Ok(CallToolResult::success(vec![ContentBlock::text(
            "implement workflow aborted: the caller receives the reason as the error",
        )]))
    }
}

impl ImplementToolsServer {
    /// Reports a tool outcome to the workflow runner.
    async fn report_finished(
        &self,
        tool: &str,
        success: bool,
        summary: Option<String>,
        abort_reason: Option<String>,
    ) {
        if let Err(_lost) = self
            .events
            .send(ToolFinished {
                id: self.id,
                workspace: self.workspace.clone(),
                tool: tool.to_owned(),
                success,
                summary,
                abort_reason,
            })
            .await
        {
            // The fact is lost: the runner no longer observes this
            // server, so the workflow can never complete or abort.
            // The agent still sees this call succeed — warn, so the
            // lost completion is diagnosable from the log.
            tracing::warn!(
                id = self.id,
                workspace = %self.workspace,
                tool,
                "the implement tool's outcome could not be reported to \
                 the workflow runner; the fact is lost and the workflow \
                 cannot complete or abort through it"
            );
        }
    }
}

#[tool_handler]
impl ServerHandler for ImplementToolsServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new(
                "kid-agentic-coding-implement-tools",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("Implement Tools"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{AbortReason, Summary};
    use serde_json::json;
    use std::env;
    use std::fs;

    fn temp_directory(name: &str) -> std::path::PathBuf {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-implement-tools-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        directory
    }

    fn server(
        receiver: mpsc::Sender<ToolFinished>,
        id: u64,
        directory: &std::path::Path,
    ) -> ImplementToolsServer {
        ImplementToolsServer::new(
            receiver,
            id,
            Directory::new(directory.to_path_buf()).expect("the temp directory is a directory"),
        )
    }

    fn result_text(result: &CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect()
    }

    #[tokio::test]
    async fn implement_summary_reports_the_summary_text() {
        let directory = temp_directory("summary");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 7, &directory);

        let result = server
            .implement_summary(Parameters(SummaryParams {
                summary: Summary::new("parser.rs became parse.rs.").expect("a valid summary"),
            }))
            .await
            .expect("the summary succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("implement workflow completed"));

        let event = receiver.recv().await.expect("a tool event arrives");
        assert_eq!(event.id, 7);
        assert_eq!(event.tool, SUMMARY_TOOL);
        assert!(event.success);
        assert_eq!(event.summary.as_deref(), Some("parser.rs became parse.rs."));
        assert_eq!(event.abort_reason, None);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn implement_abort_reports_the_reason() {
        let directory = temp_directory("abort");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 3, &directory);

        let result = server
            .implement_abort(Parameters(AbortParams {
                reason: AbortReason::new("the task conflicts with the module layout")
                    .expect("a valid abort reason"),
            }))
            .await
            .expect("the abort succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("implement workflow aborted"));

        let event = receiver.recv().await.expect("an abort event arrives");
        assert_eq!(event.id, 3);
        assert_eq!(event.tool, ABORT_TOOL);
        assert!(event.success);
        assert_eq!(event.summary, None);
        assert_eq!(
            event.abort_reason.as_deref(),
            Some("the task conflicts with the module layout")
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn a_blank_summary_is_rejected_by_the_newtype() {
        assert!(Summary::new("   ").is_err());
        // The wire format is written by hand on purpose: a blank
        // summary is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<SummaryParams>(json!({ "summary": "   " }))
            .expect_err("a blank summary is invalid");
        assert!(error.to_string().contains("must be a non-empty string"));
    }

    #[test]
    fn a_blank_abort_reason_is_rejected_by_the_newtype() {
        assert!(AbortReason::new(" \t ").is_err());
        // The wire format is written by hand on purpose: a blank
        // reason is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<AbortParams>(json!({ "reason": "" }))
            .expect_err("a blank reason is invalid");
        assert!(error.to_string().contains("must be a non-empty string"));
    }

    #[test]
    fn server_names_are_stable_for_the_agent() {
        assert_eq!(crate::SERVER_NAME, "implement-session-tools");
        assert_eq!(SUMMARY_TOOL, "implement_summary");
        assert_eq!(ABORT_TOOL, "implement_abort");
    }
}
