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

use kid_agentic_coding_paths::Directory;
use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_handler, tool_router};
use serde::Serialize;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tokio::sync::mpsc;
use tokio::task;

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
            tool_router: Self::tool_router(),
        }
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
        description = "Creates a Git commit with the given message, optionally amending the previous commit",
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
        let args: Vec<String> = if params.amend {
            ["commit", "--amend", "-m", &commit_message]
                .map(ToString::to_string)
                .to_vec()
        } else {
            ["commit", "-m", &commit_message]
                .map(ToString::to_string)
                .to_vec()
        };
        let operation = if params.amend {
            "git commit (amend)"
        } else {
            "git commit"
        };
        let result = command_result_args(self.workspace.as_path(), "git", &args, operation).await;
        self.report(ToolName::new(COMMIT_TOOL), result.is_ok())
            .await;
        result
    }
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
        let _ = self
            .events
            .send(ToolFinished {
                repo: self.workspace.clone(),
                tool,
                success,
                abort_reason,
            })
            .await;
    }
}

#[tool_handler]
impl ServerHandler for GitServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("kid-agentic-coding-git", env!("CARGO_PKG_VERSION"))
                .with_title("Git Tools"),
        )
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
    let workspace = workspace.to_path_buf();
    let program = program.to_owned();
    let args = args.to_vec();
    let output = task::spawn_blocking(move || {
        Command::new(&program)
            .args(&args)
            .current_dir(workspace)
            .stdin(Stdio::null())
            .output()
    })
    .await
    .map_err(|err| {
        McpError::internal_error(
            format!("failed to run {operation}"),
            error_data(&ErrorReason {
                reason: &err.to_string(),
            }),
        )
    })?
    .map_err(|err| {
        McpError::internal_error(
            format!("failed to execute {operation}"),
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
}
