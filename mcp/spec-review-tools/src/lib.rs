//! The spec-review session's own tools as their own MCP library: the
//! spec-review summary, the spec-review abort, and the merge-request
//! tools.
//!
//! The server is bound to the directory the caller validated: the
//! summary and abort tools are pure reports to the workflow runner and
//! touch no files — the spec-review agent reads the files through its
//! own tools. The merge-request tools are the
//! exception: they run `glab` in the bound directory and act
//! on the remote host, not on this directory. A successful
//! [`SUMMARY_TOOL`] call is the spec-review workflow's completion
//! fact: the change fulfills the requirements, and its report text is
//! the verdict the caller receives. An [`ABORT_TOOL`] call is its
//! abort fact — the deviations the spec-review found, or why the
//! change could not be reviewed at all — and travels back to the
//! caller as the workflow's error; the server reports every tool's
//! outcome over the [`tokio::sync::mpsc`] channel the caller supplies
//! — the runner observes it in-process, by wire name, without
//! depending on the agent's ACP tool announcements.
//!
//! Several spec-review workflows can be in flight at once, even for
//! the same directory: each server carries the unique `id` the runner
//! assigned to its task, by which the runner routes the fact.
//!
//! The server attaches to a spec-review session. [`serve`] starts it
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
use serde::Serialize;
use std::io::ErrorKind;
use std::path::Path;
use std::process::{Command, Stdio};
use tokio::sync::mpsc;
use tokio::task;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "spec-review-session-tools";

/// The tool whose success completes the spec-review workflow as a
/// pass.
pub const SUMMARY_TOOL: &str = "spec_review_summary";

/// The tool by which the spec-review agent aborts the spec-review
/// workflow: with the deviations it found, or with why the change
/// could not be reviewed at all.
pub const ABORT_TOOL: &str = "spec_review_abort";

/// The tool that opens a draft merge request for the current branch
/// with `glab`.
pub const GLAB_MR_CREATE_TOOL: &str = "glab_mr_create";

/// The tool that updates an existing merge request's title and
/// description with `glab`.
pub const GLAB_MR_EDIT_TOOL: &str = "glab_mr_edit";

/// A finished spec-review tool, reported to the workflow runner.
///
/// A successful [`SUMMARY_TOOL`] call is the spec-review workflow's
/// completion fact, with the agent's report in `summary`; an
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
    /// The MCP tool name, e.g. `spec_review_summary`.
    pub tool: String,
    /// Whether the tool call succeeded.
    pub success: bool,
    /// The report the agent gave, for successful [`SUMMARY_TOOL`]
    /// calls.
    pub summary: Option<String>,
    /// Why the agent aborted the workflow, for [`ABORT_TOOL`] calls.
    pub abort_reason: Option<String>,
}

/// The spec-review tools server, bound to a validated directory.
#[derive(Clone)]
pub struct SpecReviewToolsServer {
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl SpecReviewToolsServer {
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

/// Serves the spec-review tools over Streamable HTTP on an ephemeral
/// loopback port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(SpecReviewToolsServer::new(events, id, workspace)).await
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
        /// The spec-review's report: prose that names the requirements
        /// checked and the files and symbols that fulfill them, not
        /// diffs or file contents.
        pub(crate) summary: Summary,
    }

    /// The spec-review's report: a trimmed, non-empty string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub struct Summary(String);

    impl Summary {
        /// Creates the report from a non-empty, non-blank string.
        pub fn new(value: &str) -> Result<Self, SummaryError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(SummaryError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The report text.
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
        /// Why the spec-review workflow is aborted: the deviations the
        /// spec-review found, or why the change could not be reviewed
        /// at all — the error the reviewing agent reports back to the
        /// caller.
        pub(crate) reason: AbortReason,
    }

    /// Why the spec-review workflow was aborted: a trimmed, non-empty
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

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct MrCreateParams {
        /// Conventional commit type, e.g. feat, fix, refactor, chore, build, ci
        #[serde(rename = "type")]
        pub(crate) commit_type: String,
        /// Conventional commit scope (no type, not empty)
        pub(crate) scope: String,
        /// Whether this is a breaking change; include a corresponding BREAKING CHANGE note in the body
        #[serde(default)]
        pub(crate) breaking: bool,
        /// Ticket with uppercase project letters, e.g. RBP-200
        pub(crate) ticket: String,
        /// Merge commit message description (⪅35 characters, use the imperative mood)
        pub(crate) description: String,
        /// MR description (body)
        pub(crate) body: String,
    }

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct MrEditParams {
        /// MR IID
        pub(crate) number: u64,
        /// Conventional commit type, e.g. feat, fix, refactor, chore, build, ci
        #[serde(rename = "type")]
        pub(crate) commit_type: String,
        /// Conventional commit scope (no type, not empty)
        pub(crate) scope: String,
        /// Whether this is a breaking change; include a corresponding BREAKING CHANGE note in the body
        #[serde(default)]
        pub(crate) breaking: bool,
        /// Ticket with uppercase project letters, e.g. RBP-200
        pub(crate) ticket: String,
        /// Merge commit message description (⪅35 characters, use the imperative mood)
        pub(crate) description: String,
        /// New MR description (body)
        pub(crate) body: String,
    }
}
use wire::{AbortParams, MrCreateParams, MrEditParams, SummaryParams};

#[tool_router]
impl SpecReviewToolsServer {
    #[tool(
        description = "Finishes the spec-review workflow with a passing report. Call this only when the change fulfills the requirements the request carries. The report names the requirements checked and the files and symbols that fulfill them - not diffs, not file contents. The success of this call ends the workflow, and the report is the verdict the caller receives.",
        annotations(
            title = "Spec-Review Summary",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn spec_review_summary(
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
            "spec-review workflow completed: the report is the verdict the caller receives",
        )]))
    }

    #[tool(
        description = "Aborts the spec-review workflow with an error. Call this when the change does not fulfill the requirements - the reason is the deviations found, each with the requirement it concerns - or when the change cannot be reviewed at all. The reason is reported to the caller as the workflow's failure.",
        annotations(
            title = "Abort Spec-Review",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn spec_review_abort(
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
            "spec-review workflow aborted: the caller receives the reason as the error",
        )]))
    }

    #[tool(
        description = "Opens a draft merge request for the current branch with glab, in the spec-review session's repository, pushing the branch and targeting the repository's default branch. The title is composed from the conventional-commit fields as type(scope)!: ticket description, with ! after the scope for a breaking change.",
        annotations(
            title = "Create Merge Request",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn glab_mr_create(
        &self,
        Parameters(params): Parameters<MrCreateParams>,
    ) -> Result<CallToolResult, McpError> {
        let title = match build_mr_title(
            &params.commit_type,
            &params.scope,
            params.breaking,
            &params.ticket,
            &params.description,
        ) {
            Ok(title) => title,
            Err(error) => {
                self.report_finished(GLAB_MR_CREATE_TOOL, false, None, None)
                    .await;
                return Err(error);
            }
        };
        let args = glab_mr_create_args(&title, &params);
        let result =
            command_result(self.workspace.as_path(), "glab", &args, "glab mr create").await;
        self.report_finished(GLAB_MR_CREATE_TOOL, result.is_ok(), None, None)
            .await;
        result
    }

    #[tool(
        description = "Updates an existing merge request's title and description with glab, in the spec-review session's repository. The title is recomposed from the conventional-commit fields as type(scope)!: ticket description, with ! after the scope for a breaking change.",
        annotations(
            title = "Edit Merge Request",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn glab_mr_edit(
        &self,
        Parameters(params): Parameters<MrEditParams>,
    ) -> Result<CallToolResult, McpError> {
        let title = match build_mr_title(
            &params.commit_type,
            &params.scope,
            params.breaking,
            &params.ticket,
            &params.description,
        ) {
            Ok(title) => title,
            Err(error) => {
                self.report_finished(GLAB_MR_EDIT_TOOL, false, None, None)
                    .await;
                return Err(error);
            }
        };
        let args = glab_mr_edit_args(params.number, &title, &params.body);
        let result = command_result(self.workspace.as_path(), "glab", &args, "glab mr edit").await;
        self.report_finished(GLAB_MR_EDIT_TOOL, result.is_ok(), None, None)
            .await;
        result
    }
}

impl SpecReviewToolsServer {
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
                "the spec-review tool's outcome could not be reported to \
                 the workflow runner; the fact is lost and the workflow \
                 cannot complete or abort through it"
            );
        }
    }
}

/// The `glab mr create` arguments for the built `title` and `params`:
/// a draft, pushed, squash-merged merge request against the
/// repository's default branch, its source branch removed on merge.
fn glab_mr_create_args(title: &str, params: &MrCreateParams) -> Vec<String> {
    [
        "mr",
        "create",
        "--draft",
        "--push",
        "--squash-before-merge=true",
        "--remove-source-branch=true",
        "--title",
        title,
        "--description",
        params.body.as_str(),
    ]
    .map(ToOwned::to_owned)
    .to_vec()
}

/// The `glab mr edit` arguments for `number`, the rebuilt `title`,
/// and the `body`.
fn glab_mr_edit_args(number: u64, title: &str, body: &str) -> Vec<String> {
    let number = number.to_string();
    [
        "mr",
        "edit",
        number.as_str(),
        "--draft",
        "--title",
        title,
        "--description",
        body,
    ]
    .map(ToOwned::to_owned)
    .to_vec()
}

/// Builds a merge request title from the conventional-commit fields:
/// `type(scope)!: ticket description`, with `!` after the scope for a
/// breaking change.
fn build_mr_title(
    commit_type: &str,
    scope: &str,
    breaking: bool,
    ticket: &str,
    description: &str,
) -> Result<String, McpError> {
    if commit_type.is_empty() || commit_type.starts_with('-') {
        return Err(McpError::invalid_params(
            "MR title type must not be empty and must not start with '-'",
            None,
        ));
    }
    if scope.is_empty() || scope.starts_with('-') {
        return Err(McpError::invalid_params(
            "MR title scope must not be empty and must not start with '-'",
            None,
        ));
    }
    if ticket.is_empty() || ticket.starts_with('-') {
        return Err(McpError::invalid_params(
            "MR title ticket must not be empty and must not start with '-'",
            None,
        ));
    }
    if description.is_empty() {
        return Err(McpError::invalid_params(
            "MR title description must not be empty",
            None,
        ));
    }
    let breaking = if breaking { "!" } else { "" };
    Ok(format!(
        "{commit_type}({scope}){breaking}: {ticket} {description}"
    ))
}

/// The error data a failed command reports, typed so a wrong key is a
/// compile error instead of a silent runtime mismatch.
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

/// Runs `program` with `args` in the bound `workspace`: exit 0 is a
/// success carrying the combined stdout and stderr, a non-zero exit
/// is an internal error carrying status, stdout, and stderr, and a
/// command that cannot start at all is an internal error that names
/// the missing program.
async fn command_result(
    workspace: &Path,
    program: &str,
    args: &[String],
    operation: &str,
) -> Result<CallToolResult, McpError> {
    let program = program.to_owned();
    let spawned = program.clone();
    let args = args.to_vec();
    let working_directory = workspace.to_path_buf();
    let output = task::spawn_blocking(move || {
        Command::new(&spawned)
            .args(&args)
            .current_dir(&working_directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
    })
    .await
    .map_err(|err| {
        tracing::error!(?err, operation, "the pull-request task failed");
        McpError::internal_error(
            format!("failed to run {operation}"),
            error_data(&ErrorReason {
                reason: &err.to_string(),
            }),
        )
    })?
    .map_err(|err| {
        tracing::error!(?err, operation, "the command failed to execute");
        let reason = if err.kind() == ErrorKind::NotFound {
            format!("{program} is not installed")
        } else {
            err.to_string()
        };
        McpError::internal_error(
            format!("failed to execute {operation}"),
            error_data(&ErrorReason { reason: &reason }),
        )
    })?;

    let status = output.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if output.status.success() {
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "{stdout}{stderr}"
        ))]))
    } else {
        Err(McpError::internal_error(
            format!("{operation} failed: {}", stderr.trim()),
            error_data(&ProcessFailure {
                status,
                stdout: &stdout,
                stderr: &stderr,
            }),
        ))
    }
}

#[tool_handler]
impl ServerHandler for SpecReviewToolsServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new(
                "kid-agentic-coding-spec-review-tools",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("Spec-Review Tools"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{AbortReason, MrCreateParams, Summary};
    use serde_json::json;
    use std::env;
    use std::fs;

    fn temp_directory(name: &str) -> std::path::PathBuf {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-spec-review-tools-{name}-{}",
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
    ) -> SpecReviewToolsServer {
        SpecReviewToolsServer::new(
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
    async fn spec_review_summary_reports_the_report_text() {
        let directory = temp_directory("summary");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 7, &directory);

        let result = server
            .spec_review_summary(Parameters(SummaryParams {
                summary: Summary::new("The rename fulfills the naming requirement.")
                    .expect("a valid report"),
            }))
            .await
            .expect("the summary succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("spec-review workflow completed"));

        let event = receiver.recv().await.expect("a tool event arrives");
        assert_eq!(event.id, 7);
        assert_eq!(event.tool, SUMMARY_TOOL);
        assert!(event.success);
        assert_eq!(
            event.summary.as_deref(),
            Some("The rename fulfills the naming requirement.")
        );
        assert_eq!(event.abort_reason, None);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn spec_review_abort_reports_the_reason() {
        let directory = temp_directory("abort");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 3, &directory);

        let result = server
            .spec_review_abort(Parameters(AbortParams {
                reason: AbortReason::new("the parser internals are still public")
                    .expect("a valid abort reason"),
            }))
            .await
            .expect("the abort succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("spec-review workflow aborted"));

        let event = receiver.recv().await.expect("an abort event arrives");
        assert_eq!(event.id, 3);
        assert_eq!(event.tool, ABORT_TOOL);
        assert!(event.success);
        assert_eq!(event.summary, None);
        assert_eq!(
            event.abort_reason.as_deref(),
            Some("the parser internals are still public")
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
        assert_eq!(crate::SERVER_NAME, "spec-review-session-tools");
        assert_eq!(SUMMARY_TOOL, "spec_review_summary");
        assert_eq!(ABORT_TOOL, "spec_review_abort");
        assert_eq!(GLAB_MR_CREATE_TOOL, "glab_mr_create");
        assert_eq!(GLAB_MR_EDIT_TOOL, "glab_mr_edit");
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn build_mr_title_composes_parts() {
        let title = build_mr_title("feat", "mcp", true, "RBP-200", "Add spec-review tools")
            .expect("a valid title");
        assert_eq!(title, "feat(mcp)!: RBP-200 Add spec-review tools");

        let title =
            build_mr_title("fix", "app", false, "RBP-9", "Fix the parser").expect("a valid title");
        assert_eq!(title, "fix(app): RBP-9 Fix the parser");
    }

    #[test]
    fn build_mr_title_rejects_bad_parts() {
        assert!(build_mr_title("", "mcp", false, "RBP-200", "Add").is_err());
        assert!(build_mr_title("feat", "", false, "RBP-200", "Add").is_err());
        assert!(build_mr_title("feat", "mcp", false, "", "Add").is_err());
        assert!(build_mr_title("feat", "mcp", false, "RBP-200", "").is_err());
        assert!(build_mr_title("--evil", "mcp", false, "RBP-200", "Add").is_err());
    }

    fn mr_create_params() -> MrCreateParams {
        MrCreateParams {
            commit_type: "feat".to_owned(),
            scope: "mcp".to_owned(),
            breaking: true,
            ticket: "RBP-200".to_owned(),
            description: "Add spec-review tools".to_owned(),
            body: "The body.".to_owned(),
        }
    }

    #[test]
    fn glab_mr_create_args_carry_the_built_title_and_the_body() {
        let params = mr_create_params();
        let title = build_mr_title(
            &params.commit_type,
            &params.scope,
            params.breaking,
            &params.ticket,
            &params.description,
        )
        .expect("a valid title");

        let args = glab_mr_create_args(&title, &params);
        assert_eq!(
            args,
            strings(&[
                "mr",
                "create",
                "--draft",
                "--push",
                "--squash-before-merge=true",
                "--remove-source-branch=true",
                "--title",
                "feat(mcp)!: RBP-200 Add spec-review tools",
                "--description",
                "The body."
            ])
        );
    }

    #[test]
    fn glab_mr_edit_args_carry_the_number_the_title_and_the_body() {
        let args = glab_mr_edit_args(12, "fix(app): RBP-9 Fix the parser", "The body.");

        assert_eq!(
            args,
            strings(&[
                "mr",
                "edit",
                "12",
                "--draft",
                "--title",
                "fix(app): RBP-9 Fix the parser",
                "--description",
                "The body."
            ])
        );
    }

    #[tokio::test]
    async fn command_result_returns_the_combined_output_on_success() {
        let directory = temp_directory("command-success");
        let args = vec![
            "-c".to_owned(),
            "printf 'on stdout'; printf 'on stderr' >&2".to_owned(),
        ];

        let result = command_result(&directory, "sh", &args, "sh -c")
            .await
            .expect("the command succeeds");

        assert_eq!(
            result.content[0]
                .as_text()
                .expect("the result is text")
                .text,
            "on stdouton stderr"
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn command_result_includes_stderr_when_command_fails() {
        let directory = temp_directory("command-failure");
        let args = vec![
            "-c".to_owned(),
            "printf 'gh pr create failed' >&2; exit 1".to_owned(),
        ];

        let error = command_result(&directory, "sh", &args, "gh pr create")
            .await
            .expect_err("the failed command is an error");

        assert!(
            error
                .to_string()
                .contains("gh pr create failed: gh pr create failed")
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn a_missing_program_maps_to_a_not_installed_error() {
        let directory = temp_directory("not-installed");
        let error = command_result(
            &directory,
            "kid-agentic-coding-missing-binary",
            &[],
            "bogus op",
        )
        .await
        .expect_err("the missing binary is an error");

        assert!(
            error
                .to_string()
                .contains("kid-agentic-coding-missing-binary is not installed")
        );
        let _ = fs::remove_dir_all(directory);
    }
}
