//! The github-pr session's own tools as their own MCP library: the
//! github-pr summary, the github-pr abort, and the GitHub pull-request
//! tools.
//!
//! The server is bound to the directory the caller validated: the
//! summary and abort tools are pure reports to the workflow runner and
//! touch no files — the github-pr agent reads the files through its
//! own tools. The pull-request tools are the exception: they run `gh`
//! in the bound directory and act on the remote host, not on this
//! directory. The workflow is host-pure: GitHub only, via `gh`. A
//! successful [`SUMMARY_TOOL`] call is the github-pr workflow's
//! completion fact: the pull request was opened or updated, and its
//! report text — the pull request's number and URL — is the outcome
//! the caller receives. An [`ABORT_TOOL`] call is its abort fact —
//! why the pull request could not be opened or updated — and travels
//! back to the caller as the workflow's error; the server reports
//! every tool's outcome over the [`tokio::sync::mpsc`] channel the
//! caller supplies — the runner observes it in-process, by wire name,
//! without depending on the agent's ACP tool announcements.
//!
//! Several github-pr workflows can be in flight at once, even for the
//! same directory: each server carries the unique `id` the runner
//! assigned to its task, by which the runner routes the fact.
//!
//! The server attaches to a github-pr session. [`serve`] starts it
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
pub const SERVER_NAME: &str = "github-pr-session-tools";

/// The tool whose success completes the github-pr workflow as a pass.
pub const SUMMARY_TOOL: &str = "github_pr_summary";

/// The tool by which the github-pr agent aborts the github-pr
/// workflow: with why the pull request could not be opened or updated.
pub const ABORT_TOOL: &str = "github_pr_abort";

/// The tool that opens a pull request for the current branch with
/// `gh`.
pub const GH_PR_CREATE_TOOL: &str = "gh_pr_create";

/// The tool that updates an existing pull request's title, body, or
/// both with `gh`.
pub const GH_PR_EDIT_TOOL: &str = "gh_pr_edit";

/// A finished github-pr tool, reported to the workflow runner.
///
/// A successful [`SUMMARY_TOOL`] call is the github-pr workflow's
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
    /// The MCP tool name, e.g. `github_pr_summary`.
    pub tool: String,
    /// Whether the tool call succeeded.
    pub success: bool,
    /// The report the agent gave, for successful [`SUMMARY_TOOL`]
    /// calls.
    pub summary: Option<String>,
    /// Why the agent aborted the workflow, for [`ABORT_TOOL`] calls.
    pub abort_reason: Option<String>,
}

/// The github-pr tools server, bound to a validated directory.
#[derive(Clone)]
pub struct GithubPrToolsServer {
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GithubPrToolsServer {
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

/// Serves the github-pr tools over Streamable HTTP on an ephemeral
/// loopback port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    id: u64,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(GithubPrToolsServer::new(events, id, workspace)).await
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
        /// The github-pr report: prose that states the pull request's
        /// number and URL — for an update, the number and what was
        /// changed — not diffs or file contents.
        pub(crate) summary: Summary,
    }

    /// The github-pr report: a trimmed, non-empty string.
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
        /// Why the github-pr workflow is aborted: why the pull
        /// request could not be opened or updated — the error the
        /// github-pr agent reports back to the caller.
        pub(crate) reason: AbortReason,
    }

    /// Why the github-pr workflow was aborted: a trimmed, non-empty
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
    pub(crate) struct PrCreateParams {
        /// The pull request's title.
        pub(crate) title: Title,
        /// The pull request's description: TL;DR, Why, and Breaking
        /// changes as plain strings, and What and Tests each as an
        /// optional introduction plus a non-empty list of heading and
        /// body subsections; the tool renders the section headings
        /// and the subsection headings.
        pub(crate) body: ReviewBody,
    }

    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct PrEditParams {
        /// The pull request's number.
        pub(crate) number: u64,
        /// The new title; omit to keep the current one.
        pub(crate) title: Option<Title>,
        /// The new description: TL;DR, Why, and Breaking changes as
        /// plain strings, and What and Tests each as an optional
        /// introduction plus a non-empty list of heading and body
        /// subsections; the tool renders the section headings and
        /// the subsection headings. Omit to keep the current one.
        pub(crate) body: Option<ReviewBody>,
    }

    /// A pull request title: a trimmed, non-empty string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub struct Title(String);

    impl Title {
        /// Creates the title from a non-empty, non-blank string.
        pub fn new(value: &str) -> Result<Self, TitleError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(TitleError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The title text.
        #[must_use]
        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for Title {
        type Error = TitleError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not a [`Title`].
    #[derive(Debug, thiserror::Error)]
    #[error("`title` must be a non-empty string")]
    pub struct TitleError;

    /// The pull request's description: TL;DR, Why, and Breaking
    /// changes as plain strings, and What and Tests each as an
    /// optional introduction plus a non-empty list of heading and
    /// body subsections; the tool renders the section headings and
    /// the subsection headings.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Eq, JsonSchema, PartialEq)]
    pub struct ReviewBody {
        /// The description's TL;DR: a plain string.
        pub(crate) tldr: String,
        /// The description's Why is this needed?: a plain string.
        pub(crate) why: String,
        /// The description's What does this change do?: an optional
        /// introduction and a non-empty list of subsections.
        pub(crate) what: Structured,
        /// The description's How was it tested?: an optional
        /// introduction and a non-empty list of subsections.
        pub(crate) tests: Structured,
        /// The description's Breaking changes: a plain string.
        pub(crate) breaking_changes: String,
    }

    impl ReviewBody {
        /// Creates the description from its five sections: TL;DR,
        /// Why, and Breaking changes as plain strings, and What and
        /// Tests each as an optional introduction plus its
        /// subsections as (heading, body) pairs.
        pub fn new(
            tldr: &str,
            why: &str,
            what: (Option<&str>, Vec<(&str, &str)>),
            tests: (Option<&str>, Vec<(&str, &str)>),
            breaking_changes: &str,
        ) -> Result<Self, ReviewBodyError> {
            Ok(Self {
                tldr: Self::field("tldr", tldr)?,
                why: Self::field("why", why)?,
                what: Self::structured("what", what)?,
                tests: Self::structured("tests", tests)?,
                breaking_changes: Self::field("breaking_changes", breaking_changes)?,
            })
        }

        /// The description's rendered markdown: the fixed section
        /// headings in their fixed order, each plain section's text,
        /// and each structured section's introduction, when there is
        /// one, and its subsections, one blank line between every
        /// block, and no trailing newline.
        pub fn render(&self) -> String {
            let blocks = [
                Self::plain_block("## TL;DR", &self.tldr),
                Self::plain_block("## Why is this needed?", &self.why),
                Self::structured_block("## What does this change do?", &self.what),
                Self::structured_block("## How was it tested?", &self.tests),
                Self::plain_block("## Breaking changes", &self.breaking_changes),
            ];
            blocks.join("\n\n")
        }

        /// A plain section's block: its fixed heading, then its text.
        fn plain_block(heading: &str, text: &str) -> String {
            format!("{heading}\n{text}")
        }

        /// A structured section's block: its fixed heading, its
        /// introduction when there is one, then its subsections;
        /// after the heading, the blocks sit one blank line apart.
        fn structured_block(heading: &str, section: &Structured) -> String {
            let mut blocks = vec![];
            if let Some(introduction) = &section.introduction {
                blocks.push(introduction.clone());
            }
            for subsection in &section.sections {
                blocks.push(format!("### {}\n{}", subsection.heading, subsection.body));
            }
            format!("{heading}\n{}", blocks.join("\n\n"))
        }

        /// Validates a structured section's introduction and its
        /// subsections, trimming every value before it is stored.
        fn structured(
            path: &str,
            (introduction, sections): (Option<&str>, Vec<(&str, &str)>),
        ) -> Result<Structured, ReviewBodyError> {
            let introduction = introduction
                .map(|introduction| Self::field(&format!("{path}.introduction"), introduction))
                .transpose()?;
            if sections.is_empty() {
                return Err(ReviewBodyError::NoSections {
                    path: format!("{path}.sections"),
                });
            }
            let sections = sections
                .into_iter()
                .enumerate()
                .map(|(index, (heading, body))| {
                    Ok(Subsection {
                        heading: Self::field(
                            &format!("{path}.sections[{index}].heading"),
                            heading,
                        )?,
                        body: Self::field(&format!("{path}.sections[{index}].body"), body)?,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Structured {
                introduction,
                sections,
            })
        }

        /// Validates a value, trimming it before it is stored, and
        /// names the blank field in the error.
        fn field(path: &str, value: &str) -> Result<String, ReviewBodyError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(ReviewBodyError::Empty {
                    path: path.to_owned(),
                });
            }
            Ok(value.to_owned())
        }
    }

    impl<'de> Deserialize<'de> for ReviewBody {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            // The raw wire shape. The validation in `new` is the only
            // deserialize path, so a blank value is rejected on the
            // wire as well.
            #[derive(Deserialize)]
            struct Raw {
                tldr: String,
                why: String,
                what: Structured,
                tests: Structured,
                breaking_changes: String,
            }

            let raw = Raw::deserialize(deserializer)?;
            fn structured(raw: &Structured) -> (Option<&str>, Vec<(&str, &str)>) {
                (
                    raw.introduction.as_deref(),
                    raw.sections
                        .iter()
                        .map(|sub| (sub.heading.as_str(), sub.body.as_str()))
                        .collect(),
                )
            }
            ReviewBody::new(
                &raw.tldr,
                &raw.why,
                structured(&raw.what),
                structured(&raw.tests),
                &raw.breaking_changes,
            )
            .map_err(serde::de::Error::custom)
        }
    }

    /// One of the description's structured sections — What and
    /// Tests: an optional introduction and a non-empty list of
    /// subsections.
    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    pub struct Structured {
        /// The section's introduction; none when the section has
        /// none.
        #[serde(default)]
        pub(crate) introduction: Option<String>,
        /// The section's subsections: at least one.
        pub(crate) sections: Vec<Subsection>,
    }

    /// A subsection of a structured section: its heading and its
    /// body.
    #[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
    pub struct Subsection {
        /// The subsection's heading.
        pub(crate) heading: String,
        /// The subsection's body.
        pub(crate) body: String,
    }

    /// Why a set of sections is not a [`ReviewBody`]: which field is
    /// blank, or which structured section has no subsections.
    #[derive(Debug, thiserror::Error)]
    pub enum ReviewBodyError {
        /// A string field is blank.
        #[error("`{path}` must be a non-empty string")]
        Empty {
            /// The blank field's path, e.g. `what.sections[0].heading`.
            path: String,
        },
        /// A structured section has no subsections.
        #[error("`{path}` must contain at least one section")]
        NoSections {
            /// The structured section's subsections path, e.g.
            /// `what.sections`.
            path: String,
        },
    }
}
use wire::{AbortParams, PrCreateParams, PrEditParams, ReviewBody, SummaryParams, Title};

#[tool_router]
impl GithubPrToolsServer {
    #[tool(
        description = "Finishes the github-pr workflow with a passing report. Call this only after the pull request was opened or updated. The report states the pull request's number and URL from the gh tool's output - for an update, the number and what was changed. The success of this call ends the workflow, and the report is the outcome the caller receives.",
        annotations(
            title = "GitHub PR Summary",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn github_pr_summary(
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
            "github-pr workflow completed: the report is the outcome the caller receives",
        )]))
    }

    #[tool(
        description = "Aborts the github-pr workflow with an error. Call this when the pull request could not be opened or updated - the reason is the failure, e.g. the gh tool's error output. The reason is reported to the caller as the workflow's failure.",
        annotations(
            title = "Abort GitHub PR",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn github_pr_abort(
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
            "github-pr workflow aborted: the caller receives the reason as the error",
        )]))
    }

    #[tool(
        description = "Opens a pull request for the current branch with gh, in the github-pr session's repository, targeting the repository's default branch. The body takes TL;DR, Why, and Breaking changes as plain strings, and What and Tests each as an optional introduction plus a non-empty list of heading and body subsections: the tool renders the section headings and the subsection headings.",
        annotations(
            title = "Create Pull Request",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn gh_pr_create(
        &self,
        Parameters(params): Parameters<PrCreateParams>,
    ) -> Result<CallToolResult, McpError> {
        let args = gh_pr_create_args(&params);
        let result = command_result(self.workspace.as_path(), "gh", &args, "gh pr create").await;
        self.report_finished(GH_PR_CREATE_TOOL, result.is_ok(), None, None)
            .await;
        result
    }

    #[tool(
        description = "Updates an existing pull request's title, body, or both with gh, in the github-pr session's repository; only the fields present change. The body takes TL;DR, Why, and Breaking changes as plain strings, and What and Tests each as an optional introduction plus a non-empty list of heading and body subsections: the tool renders the section headings and the subsection headings.",
        annotations(
            title = "Edit Pull Request",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn gh_pr_edit(
        &self,
        Parameters(params): Parameters<PrEditParams>,
    ) -> Result<CallToolResult, McpError> {
        if params.number == 0 {
            self.report_finished(GH_PR_EDIT_TOOL, false, None, None)
                .await;
            return Err(McpError::invalid_params(
                "`number` must be a positive pull request number",
                None,
            ));
        }
        let title = params.title.as_ref();
        let body = params.body.as_ref();
        if title.is_none() && body.is_none() {
            self.report_finished(GH_PR_EDIT_TOOL, false, None, None)
                .await;
            return Err(McpError::invalid_params(
                "give a `title`, a `body`, or both: the edit has nothing to change otherwise",
                None,
            ));
        }
        let args = gh_pr_edit_args(params.number, title, body);
        let result = command_result(self.workspace.as_path(), "gh", &args, "gh pr edit").await;
        self.report_finished(GH_PR_EDIT_TOOL, result.is_ok(), None, None)
            .await;
        result
    }
}

impl GithubPrToolsServer {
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
                "the github-pr tool's outcome could not be reported to \
                 the workflow runner; the fact is lost and the workflow \
                 cannot complete or abort through it"
            );
        }
    }
}

/// The `gh pr create` arguments for `params`: the title and the
/// rendered body against the repository's default branch.
fn gh_pr_create_args(params: &PrCreateParams) -> Vec<String> {
    let body = params.body.render();
    [
        "pr",
        "create",
        "--title",
        params.title.as_str(),
        "--body",
        body.as_str(),
    ]
    .map(ToOwned::to_owned)
    .to_vec()
}

/// The `gh pr edit` arguments for `number` and the fields present:
/// `--title` and `--body` only for the fields that are there, so a
/// partial update touches only those fields.
fn gh_pr_edit_args(number: u64, title: Option<&Title>, body: Option<&ReviewBody>) -> Vec<String> {
    let mut args = vec!["pr".to_owned(), "edit".to_owned(), number.to_string()];
    if let Some(title) = title {
        args.push("--title".to_owned());
        args.push(title.as_str().to_owned());
    }
    if let Some(body) = body {
        args.push("--body".to_owned());
        args.push(body.render());
    }
    args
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
impl ServerHandler for GithubPrToolsServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new(
                "kid-agentic-coding-github-pr-tools",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("GitHub PR Tools"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{AbortReason, PrCreateParams, PrEditParams, ReviewBody, Summary, Title};
    use serde_json::json;
    use std::env;
    use std::fs;

    fn temp_directory(name: &str) -> std::path::PathBuf {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-github-pr-tools-{name}-{}",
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
    ) -> GithubPrToolsServer {
        GithubPrToolsServer::new(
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
    async fn github_pr_summary_reports_the_report_text() {
        let directory = temp_directory("summary");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 7, &directory);

        let result = server
            .github_pr_summary(Parameters(SummaryParams {
                summary: Summary::new("Pull request 7 opened: https://github.com/org/repo/pull/7")
                    .expect("a valid report"),
            }))
            .await
            .expect("the summary succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("github-pr workflow completed"));

        let event = receiver.recv().await.expect("a tool event arrives");
        assert_eq!(event.id, 7);
        assert_eq!(event.tool, SUMMARY_TOOL);
        assert!(event.success);
        assert_eq!(
            event.summary.as_deref(),
            Some("Pull request 7 opened: https://github.com/org/repo/pull/7")
        );
        assert_eq!(event.abort_reason, None);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn github_pr_abort_reports_the_reason() {
        let directory = temp_directory("abort");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 3, &directory);

        let result = server
            .github_pr_abort(Parameters(AbortParams {
                reason: AbortReason::new("gh is not installed").expect("a valid abort reason"),
            }))
            .await
            .expect("the abort succeeds");
        assert!(!result.is_error.unwrap_or(true));
        assert!(result_text(&result).contains("github-pr workflow aborted"));

        let event = receiver.recv().await.expect("an abort event arrives");
        assert_eq!(event.id, 3);
        assert_eq!(event.tool, ABORT_TOOL);
        assert!(event.success);
        assert_eq!(event.summary, None);
        assert_eq!(event.abort_reason.as_deref(), Some("gh is not installed"));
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
        assert_eq!(crate::SERVER_NAME, "github-pr-session-tools");
        assert_eq!(SUMMARY_TOOL, "github_pr_summary");
        assert_eq!(ABORT_TOOL, "github_pr_abort");
        assert_eq!(GH_PR_CREATE_TOOL, "gh_pr_create");
        assert_eq!(GH_PR_EDIT_TOOL, "gh_pr_edit");
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn gh_pr_create_args_carry_the_title_and_the_body() {
        let args = gh_pr_create_args(&PrCreateParams {
            title: Title::new("Rename the parser module to parse").expect("a valid title"),
            body: ReviewBody::new(
                "The parser module is named parse now.",
                "The module's name no longer matches its contents.",
                (
                    None,
                    vec![(
                        "The rename",
                        "parser.rs became parse.rs, and its callers follow.",
                    )],
                ),
                (
                    None,
                    vec![(
                        "The suite",
                        "The crate's test suite passes against the renamed module.",
                    )],
                ),
                "None: the rename is internal.",
            )
            .expect("a valid body"),
        });

        assert_eq!(
            args,
            strings(&[
                "pr",
                "create",
                "--title",
                "Rename the parser module to parse",
                "--body",
                "## TL;DR\n\
                 The parser module is named parse now.\n\n\
                 ## Why is this needed?\n\
                 The module's name no longer matches its contents.\n\n\
                 ## What does this change do?\n\
                 ### The rename\n\
                 parser.rs became parse.rs, and its callers follow.\n\n\
                 ## How was it tested?\n\
                 ### The suite\n\
                 The crate's test suite passes against the renamed module.\n\n\
                 ## Breaking changes\n\
                 None: the rename is internal."
            ])
        );
    }

    #[test]
    fn gh_pr_edit_args_carry_only_the_fields_present() {
        let title = Title::new("New title").expect("a valid title");
        let body = ReviewBody::new(
            "The change, in one line.",
            "The reason, in one line.",
            (None, vec![("The mechanics", "The mechanics, in one line.")]),
            (None, vec![("The proof", "The proof, in one line.")]),
            "None: the edit is internal.",
        )
        .expect("a valid body");

        let both = gh_pr_edit_args(7, Some(&title), Some(&body));
        assert_eq!(
            both,
            strings(&[
                "pr",
                "edit",
                "7",
                "--title",
                "New title",
                "--body",
                "## TL;DR\n\
                 The change, in one line.\n\n\
                 ## Why is this needed?\n\
                 The reason, in one line.\n\n\
                 ## What does this change do?\n\
                 ### The mechanics\n\
                 The mechanics, in one line.\n\n\
                 ## How was it tested?\n\
                 ### The proof\n\
                 The proof, in one line.\n\n\
                 ## Breaking changes\n\
                 None: the edit is internal."
            ])
        );

        let title_only = gh_pr_edit_args(7, Some(&title), None);
        assert_eq!(
            title_only,
            strings(&["pr", "edit", "7", "--title", "New title"])
        );

        let body_only = gh_pr_edit_args(7, None, Some(&body));
        assert_eq!(
            body_only,
            strings(&[
                "pr",
                "edit",
                "7",
                "--body",
                "## TL;DR\n\
                 The change, in one line.\n\n\
                 ## Why is this needed?\n\
                 The reason, in one line.\n\n\
                 ## What does this change do?\n\
                 ### The mechanics\n\
                 The mechanics, in one line.\n\n\
                 ## How was it tested?\n\
                 ### The proof\n\
                 The proof, in one line.\n\n\
                 ## Breaking changes\n\
                 None: the edit is internal."
            ])
        );
    }

    #[tokio::test]
    async fn gh_pr_edit_rejects_zero_and_an_edit_without_title_or_body() {
        let directory = temp_directory("pr-edit");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = server(events, 5, &directory);

        let error = server
            .gh_pr_edit(Parameters(PrEditParams {
                number: 0,
                title: Some(Title::new("New title").expect("a valid title")),
                body: None,
            }))
            .await
            .expect_err("number 0 is rejected");
        assert!(
            error
                .to_string()
                .contains("`number` must be a positive pull request number")
        );

        let event = receiver.recv().await.expect("a failure fact arrives");
        assert_eq!(event.tool, GH_PR_EDIT_TOOL);
        assert!(!event.success);
        assert_eq!(event.summary, None);
        assert_eq!(event.abort_reason, None);

        let error = server
            .gh_pr_edit(Parameters(PrEditParams {
                number: 3,
                title: None,
                body: None,
            }))
            .await
            .expect_err("an edit without title or body is rejected");
        assert!(
            error
                .to_string()
                .contains("the edit has nothing to change otherwise")
        );

        let event = receiver.recv().await.expect("a failure fact arrives");
        assert_eq!(event.tool, GH_PR_EDIT_TOOL);
        assert!(!event.success);
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn a_blank_pr_title_is_rejected_by_the_newtype() {
        assert!(Title::new("   ").is_err());
        // The wire format is written by hand on purpose: a blank
        // title is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<PrCreateParams>(json!({
            "title": "  ",
            "body": {
                "tldr": "The change.",
                "why": "The reason.",
                "what": {
                    "sections": [{ "heading": "The mechanics", "body": "The detail." }]
                },
                "tests": {
                    "sections": [{ "heading": "The proof", "body": "It passes." }]
                },
                "breaking_changes": "None."
            }
        }))
        .expect_err("a blank title is invalid");
        assert!(error.to_string().contains("must be a non-empty string"));
    }

    #[test]
    fn a_review_body_renders_the_fixed_section_titles_in_order() {
        let body = ReviewBody::new(
            "The parser module is named parse now.",
            "The module's name no longer matches its contents.",
            (
                None,
                vec![(
                    "The rename",
                    "parser.rs became parse.rs, and its callers follow.",
                )],
            ),
            (
                None,
                vec![(
                    "The suite",
                    "The crate's test suite passes against the renamed module.",
                )],
            ),
            "None: the rename is internal, and the public API is unchanged.",
        )
        .expect("a valid body");

        assert_eq!(
            body.render(),
            "## TL;DR\n\
             The parser module is named parse now.\n\n\
             ## Why is this needed?\n\
             The module's name no longer matches its contents.\n\n\
             ## What does this change do?\n\
             ### The rename\n\
             parser.rs became parse.rs, and its callers follow.\n\n\
             ## How was it tested?\n\
             ### The suite\n\
             The crate's test suite passes against the renamed module.\n\n\
             ## Breaking changes\n\
             None: the rename is internal, and the public API is unchanged."
        );
        // The render has no trailing newline: the description ends
        // where the last section's content ends.
        assert!(!body.render().ends_with('\n'));
    }

    #[test]
    fn a_review_body_renders_the_introduction_and_subsections() {
        let body = ReviewBody::new(
            "Concurrent runs get their own transcript tabs.",
            "The tab model treated a key as a lock instead of a label.",
            (
                Some("A key now holds one tab per concurrent run."),
                vec![
                    (
                        "The runtime problem",
                        "A second run of one key collided and lost its prompts.",
                    ),
                    (
                        "The test acknowledgment",
                        "Two tests prove both halves of the fix.",
                    ),
                ],
            ),
            (
                None,
                vec![("The collision and the teardown scenarios", "They pass.")],
            ),
            "None: the tab model is internal to the TUI.",
        )
        .expect("a valid body");

        assert_eq!(
            body.render(),
            "## TL;DR\n\
             Concurrent runs get their own transcript tabs.\n\n\
             ## Why is this needed?\n\
             The tab model treated a key as a lock instead of a label.\n\n\
             ## What does this change do?\n\
             A key now holds one tab per concurrent run.\n\n\
             ### The runtime problem\n\
             A second run of one key collided and lost its prompts.\n\n\
             ### The test acknowledgment\n\
             Two tests prove both halves of the fix.\n\n\
             ## How was it tested?\n\
             ### The collision and the teardown scenarios\n\
             They pass.\n\n\
             ## Breaking changes\n\
             None: the tab model is internal to the TUI."
        );
    }

    #[test]
    fn a_review_body_renders_trimmed_content() {
        let body = ReviewBody::new(
            "  The change, padded.  ",
            "  The reason, padded.  ",
            (
                Some("  The mechanics, padded.  "),
                vec![("  The concern, padded.  ", "  The detail, padded.  ")],
            ),
            (
                None,
                vec![("  The proof, padded.  ", "  It passes, padded.  ")],
            ),
            "  None, padded.  ",
        )
        .expect("a valid body");

        // Validation trimmed every value before the render.
        assert!(body.render().contains("## TL;DR\nThe change, padded."));
        assert!(
            body.render()
                .contains("### The concern, padded.\nThe detail, padded.")
        );
        assert!(!body.render().contains("  "));
    }

    #[test]
    fn a_blank_tldr_is_rejected_by_the_body() {
        let error = ReviewBody::new(
            "   ",
            "The reason.",
            (None, vec![("The mechanics", "The detail.")]),
            (None, vec![("The proof", "It passes.")]),
            "None.",
        )
        .expect_err("a blank tldr is invalid");
        assert_eq!(error.to_string(), "`tldr` must be a non-empty string");
    }

    #[test]
    fn a_blank_introduction_is_rejected_by_the_body() {
        let error = ReviewBody::new(
            "The change.",
            "The reason.",
            (Some("   "), vec![("The mechanics", "The detail.")]),
            (None, vec![("The proof", "It passes.")]),
            "None.",
        )
        .expect_err("a blank introduction is invalid");
        assert_eq!(
            error.to_string(),
            "`what.introduction` must be a non-empty string"
        );
    }

    #[test]
    fn a_blank_subsection_heading_is_rejected_by_the_body() {
        let error = ReviewBody::new(
            "The change.",
            "The reason.",
            (None, vec![("   ", "The detail.")]),
            (None, vec![("The proof", "It passes.")]),
            "None.",
        )
        .expect_err("a blank subsection heading is invalid");
        assert_eq!(
            error.to_string(),
            "`what.sections[0].heading` must be a non-empty string"
        );
    }

    #[test]
    fn a_blank_subsection_body_is_rejected_by_the_body() {
        let error = ReviewBody::new(
            "The change.",
            "The reason.",
            (None, vec![("The mechanics", "   ")]),
            (None, vec![("The proof", "It passes.")]),
            "None.",
        )
        .expect_err("a blank subsection body is invalid");
        assert_eq!(
            error.to_string(),
            "`what.sections[0].body` must be a non-empty string"
        );
    }

    #[test]
    fn an_empty_subsection_list_is_rejected_by_the_body() {
        let error = ReviewBody::new(
            "The change.",
            "The reason.",
            (None, vec![]),
            (None, vec![("The proof", "It passes.")]),
            "None.",
        )
        .expect_err("a subsection-less structured section is invalid");
        assert_eq!(
            error.to_string(),
            "`what.sections` must contain at least one section"
        );
    }

    #[test]
    fn a_blank_plain_field_is_rejected_on_the_wire() {
        // The wire format is written by hand on purpose: a blank
        // plain field is invalid, so the typed struct cannot carry
        // it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<PrCreateParams>(json!({
            "title": "Rename the parser module to parse",
            "body": {
                "tldr": "The change.",
                "why": "   ",
                "what": {
                    "sections": [{ "heading": "The mechanics", "body": "The detail." }]
                },
                "tests": {
                    "sections": [{ "heading": "The proof", "body": "It passes." }]
                },
                "breaking_changes": "None."
            }
        }))
        .expect_err("a blank plain field is invalid");
        assert!(
            error
                .to_string()
                .contains("`why` must be a non-empty string")
        );
    }

    #[test]
    fn a_blank_later_subsection_heading_is_rejected_on_the_wire() {
        // The wire format is written by hand on purpose: a blank
        // subsection heading is invalid, and the error names the
        // subsection by its index.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<PrCreateParams>(json!({
            "title": "Rename the parser module to parse",
            "body": {
                "tldr": "The change.",
                "why": "The reason.",
                "what": {
                    "introduction": "The mechanics.",
                    "sections": [
                        { "heading": "The first concern", "body": "The detail." },
                        { "heading": "   ", "body": "The detail." }
                    ]
                },
                "tests": {
                    "sections": [{ "heading": "The proof", "body": "It passes." }]
                },
                "breaking_changes": "None."
            }
        }))
        .expect_err("a blank subsection heading is invalid");
        assert!(
            error
                .to_string()
                .contains("`what.sections[1].heading` must be a non-empty string")
        );
    }

    #[test]
    fn an_empty_subsection_list_is_rejected_on_the_wire() {
        // The wire format is written by hand on purpose: a
        // structured section without subsections is invalid, so the
        // typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<PrCreateParams>(json!({
            "title": "Rename the parser module to parse",
            "body": {
                "tldr": "The change.",
                "why": "The reason.",
                "what": { "sections": [] },
                "tests": {
                    "sections": [{ "heading": "The proof", "body": "It passes." }]
                },
                "breaking_changes": "None."
            }
        }))
        .expect_err("a subsection-less structured section is invalid");
        assert!(
            error
                .to_string()
                .contains("`what.sections` must contain at least one section")
        );
    }

    #[test]
    fn a_missing_or_null_introduction_is_accepted_on_the_wire() {
        // The wire format is written by hand on purpose: the
        // introduction key is optional, and absent and null both
        // mean the section has no introduction.
        #[expect(
            clippy::disallowed_macros,
            reason = "the wire format is written by hand on purpose"
        )]
        let params = serde_json::from_value::<PrCreateParams>(json!({
            "title": "Rename the parser module to parse",
            "body": {
                "tldr": "The change.",
                "why": "The reason.",
                "what": {
                    "sections": [{ "heading": "The mechanics", "body": "The detail." }]
                },
                "tests": {
                    "introduction": null,
                    "sections": [{ "heading": "The proof", "body": "It passes." }]
                },
                "breaking_changes": "None."
            }
        }))
        .expect("a missing or null introduction is accepted");
        // Neither section carries an introduction, so the render
        // goes straight from the section heading to the subsections.
        assert!(
            params
                .body
                .render()
                .contains("## What does this change do?\n### The mechanics")
        );
        assert!(
            params
                .body
                .render()
                .contains("## How was it tested?\n### The proof")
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
