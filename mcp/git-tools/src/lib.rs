//! The git tools as their own MCP library: a read server
//! (`git_status`, `git_diff`) and a write server (`git_add`,
//! `git_commit`, and the commit-fix abort `commit_fix_abort`).
//!
//! Reading and writing are two separate servers, not one server behind
//! a flag. Which of the two a session receives *is* the write policy:
//! the read server may go to any session, because reading a
//! repository's state changes nothing; the write server goes only to
//! the sessions a human has approved for writes. A session without
//! the write server cannot stage or commit through this crate — its
//! agent never sees the write tools at all.
//!
//! Both servers are bound to the directory the caller validated: the
//! tools run `git` in that directory without re-checking it. A
//! `git_commit` success is the commit-fix workflow's completion fact,
//! and a `commit_fix_abort` call is its abort fact, so the write
//! server reports every tool's outcome over the
//! [`tokio::sync::mpsc`] channel the caller supplies — the runner
//! observes it in-process, by wire name, without depending on the
//! agent's ACP tool announcements. The read server reports through a
//! channel of its own: the runner routes a fix session's facts by the
//! repository they ran in, and a session that owns no fix — an
//! explore session — drains its channel instead.
//!
//! A [`read::serve`] and a [`write::serve`] function start each
//! server over Streamable HTTP on an ephemeral loopback port, the
//! same transport every session-bound server in this workspace uses.

#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives in this module build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod commit;
mod http;

pub mod read;
pub mod write;

pub use commit::{CommitMessageError, CommitParams, CommitType, build_commit_message};
pub use http::RunningServer;

use paths::Directory;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::serde::Serialize;
use std::fmt;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;
use tokio::sync::mpsc;

/// A finished git tool, reported to the workflow runner.
///
/// A successful [`write::COMMIT_TOOL`] call is the commit-fix
/// workflow's completion fact; a [`write::ABORT_TOOL`] call is its
/// abort fact, with the agent's reason in `abort_reason`. The
/// read-only tools' facts are observational: the runner drops them
/// unless a fix owns the repository they ran in.
#[derive(Debug)]
pub struct ToolFinished {
    /// The repository the tool ran in: the server's bound workspace,
    /// by which the runner routes the fact to the fix that owns it.
    pub repo: Directory,
    /// The MCP tool name, e.g. `git_commit`.
    pub tool: ToolName,
    /// Whether the tool call succeeded.
    pub success: bool,
    /// Why the agent aborted the workflow, for [`write::ABORT_TOOL`] calls.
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

/// Reports a finished git tool to the workflow runner.
///
/// Shared by both servers, so a lost fact is logged the same way
/// whichever server lost it: the runner no longer observes the
/// server, so the workflow can never complete or abort through it.
/// The agent still sees the call succeed — warn, so the lost fact is
/// diagnosable from the log.
pub(crate) async fn report_finished(
    events: &mpsc::Sender<ToolFinished>,
    repo: &Directory,
    tool: ToolName,
    success: bool,
    abort_reason: Option<String>,
) {
    let name = tool.clone();
    if let Err(_lost) = events
        .send(ToolFinished {
            repo: repo.clone(),
            tool,
            success,
            abort_reason,
        })
        .await
    {
        tracing::warn!(
            repo = %repo,
            tool = %name,
            success,
            "the git tool's outcome could not be reported to the \
             workflow runner; the fact is lost and the workflow \
             cannot complete or abort through it"
        );
    }
}

/// Runs the commit command in `workspace` and reports the fact to the
/// runner: a `git_commit` success is the commit-fix workflow's
/// completion fact, so the event carries the command's outcome, not
/// the call's acceptance.
pub(crate) async fn commit_once(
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
    report_finished(
        &events,
        &workspace,
        ToolName::new(write::COMMIT_TOOL),
        success,
        None,
    )
    .await;
    result
}

#[derive(Debug)]
pub(crate) struct ProcessOutput {
    status: i32,
    stdout: String,
    stderr: String,
}

/// The error data a failed git command reports, typed so a wrong key
/// is a compile error instead of a silent runtime mismatch.
#[derive(Serialize)]
pub(crate) struct ProcessFailure<'a> {
    status: i32,
    stdout: &'a str,
    stderr: &'a str,
}

/// The error data a failed operation reports, typed so a wrong key is
/// a compile error instead of a silent runtime mismatch.
#[derive(Serialize)]
pub(crate) struct ErrorReason<'a> {
    reason: &'a str,
}

/// Serializes a typed error payload for [`McpError::internal_error`].
pub(crate) fn error_data(payload: &impl Serialize) -> Option<serde_json::Value> {
    Some(serde_json::to_value(payload).expect("typed error payloads serialize"))
}

pub(crate) async fn command_result(
    workspace: &Path,
    program: &str,
    args: &[&str],
    operation: &str,
) -> Result<CallToolResult, McpError> {
    let args = args.iter().map(ToString::to_string).collect::<Vec<_>>();
    command_result_args(workspace, program, &args, operation).await
}

pub(crate) async fn command_result_args(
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

pub(crate) async fn run_process(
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
pub(crate) mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::process::Command;
    use std::{env, fs, process};

    /// A fresh Git repository in a temp directory, configured to
    /// commit: the fixture every test that runs `git` against a
    /// repository builds on.
    pub(crate) fn temp_git_repo(name: &str) -> PathBuf {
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

    /// A plain temp directory that is not a Git repository: the
    /// fixture for the read tools' failure path, where `git` fails
    /// with "not a git repository".
    pub(crate) fn temp_directory(name: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-git-tools-{name}-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        directory
    }

    pub(crate) fn assert_git_finished(event: ToolFinished, tool: &str, success: bool) {
        assert_eq!(event.tool.as_str(), tool);
        assert_eq!(event.success, success);
        assert_eq!(event.abort_reason, None);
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

    #[test]
    fn server_names_are_stable_for_the_agent() {
        assert_eq!(crate::read::SERVER_NAME, "git-read-tools");
        assert_eq!(crate::write::SERVER_NAME, "git-write-tools");
        assert_eq!(crate::write::COMMIT_TOOL, "git_commit");
        assert_eq!(crate::write::ABORT_TOOL, "commit_fix_abort");
    }
}
