//! The git tools servers over Streamable HTTP: served in-process and
//! driven by an MCP client, the way an agent would.

use git_tools::{CommitParams, CommitType, ToolFinished};
use paths::Directory;
use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::transport::StreamableHttpClientTransport;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::{self, Command, Output};
use tokio::sync::mpsc;

async fn connect(url: &str) -> rmcp::service::RunningService<rmcp::service::RoleClient, ()> {
    ().serve(StreamableHttpClientTransport::from_uri(url.to_owned()))
        .await
        .expect("client connects")
}

fn arguments(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().cloned().unwrap_or_default()
}

/// The typed commit parameters, serialized to the tool's wire format:
/// a misspelled or missing field is a compile error here, not a
/// runtime rejection on the server.
fn commit_arguments(
    commit_type: &str,
    description: &str,
    body: &str,
) -> serde_json::Map<String, serde_json::Value> {
    arguments(
        serde_json::to_value(CommitParams {
            commit_type: CommitType::new(commit_type).expect("a valid commit type"),
            scope: None,
            description: description.to_owned(),
            body: body.to_owned(),
            breaking_change_note: None,
            amend: false,
        })
        .expect("commit parameters serialize"),
    )
}

fn git(args: &[&str], directory: &PathBuf) -> Output {
    Command::new("git")
        .args(args)
        .current_dir(directory)
        .output()
        .expect("git runs")
}

fn result_text(result: &CallToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| block.as_text())
        .map(|block| block.text.clone())
        .collect()
}

fn assert_git_finished(event: ToolFinished, tool: &str, success: bool) {
    assert_eq!(event.tool.as_str(), tool);
    assert_eq!(event.success, success);
}

fn temp_git_repo(name: &str) -> PathBuf {
    let directory = env::temp_dir().join(format!(
        "kid-agentic-coding-git-tools-{name}-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create temp directory");
    for args in [
        ["init", "--quiet", "--initial-branch=main"],
        ["config", "user.email", "test@example.com"],
        ["config", "user.name", "Test"],
    ] {
        let output = git(&args, &directory);
        assert!(output.status.success(), "git {args:?} runs");
    }
    directory
}

#[tokio::test]
async fn the_git_read_server_exposes_the_read_tools_over_http() {
    let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
    let directory = temp_git_repo("git-read");
    let server = git_tools::read::serve(
        events,
        Directory::new(directory.clone()).expect("the temp repo is a directory"),
    )
    .await
    .expect("server starts");

    let client = connect(&server.url).await;
    let tools = client.list_tools(None).await.expect("tools list");
    let names = tools
        .tools
        .into_iter()
        .map(|tool| tool.name)
        .collect::<Vec<_>>();
    let expected = ["git_diff", "git_status"].to_vec();
    assert_eq!(names, expected);
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}

#[tokio::test]
async fn the_git_write_server_exposes_the_write_tools_over_http() {
    let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
    let directory = temp_git_repo("git-write");
    let server = git_tools::write::serve(
        events,
        Directory::new(directory.clone()).expect("the temp repo is a directory"),
    )
    .await
    .expect("server starts");

    let client = connect(&server.url).await;
    let tools = client.list_tools(None).await.expect("tools list");
    let names = tools
        .tools
        .into_iter()
        .map(|tool| tool.name)
        .collect::<Vec<_>>();
    let expected = ["commit_fix_abort", "git_add", "git_commit"].to_vec();
    assert_eq!(names, expected);
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}

#[tokio::test]
async fn the_git_commit_tool_commits_staged_changes_and_reports_the_event() {
    let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
    let directory = temp_git_repo("git-commit");
    let server = git_tools::write::serve(
        events,
        Directory::new(directory.clone()).expect("the temp repo is a directory"),
    )
    .await
    .expect("server starts");

    let client = connect(&server.url).await;
    fs::write(directory.join("file.txt"), "content").expect("write file");
    git(&["add", "file.txt"], &directory);

    let result = client
        .call_tool(
            CallToolRequestParams::new("git_commit").with_arguments(commit_arguments(
                "feat",
                "Add a file",
                "Add the file.",
            )),
        )
        .await
        .expect("tool call succeeds");
    assert_eq!(result.is_error, Some(false));

    let event = receiver.recv().await.expect("a git event arrives");
    assert_git_finished(event, "git_commit", true);

    let log = git(&["log", "-1", "--pretty=%s"], &directory);
    assert!(log.status.success());
    assert_eq!(
        String::from_utf8_lossy(&log.stdout).trim(),
        "feat: add a file"
    );
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}

#[tokio::test]
async fn the_git_commit_tool_reports_validation_errors_without_committing() {
    let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
    let directory = temp_git_repo("git-commit-invalid");
    let server = git_tools::write::serve(
        events,
        Directory::new(directory.clone()).expect("the temp repo is a directory"),
    )
    .await
    .expect("server starts");

    let client = connect(&server.url).await;
    fs::write(directory.join("file.txt"), "content").expect("write file");
    git(&["add", "file.txt"], &directory);

    // An invalid commit type is rejected by the `CommitType` newtype at
    // deserialization: the tool call fails before any git command runs,
    // and no git event is reported. The wire format is written by hand
    // on purpose: `CommitType::new("bogus")` fails, so the malformed
    // wire format cannot be built from the typed struct.
    #[expect(
        clippy::disallowed_macros,
        reason = "the invalid commit type cannot be built through the typed struct"
    )]
    let outcome = client
        .call_tool(
            CallToolRequestParams::new("git_commit").with_arguments(arguments(serde_json::json!({
                "type": "bogus",
                "description": "Invalid type",
                "body": "A body.",
            }))),
        )
        .await;
    match outcome {
        Err(error) => assert!(error.to_string().contains("invalid commit type")),
        Ok(result) => {
            assert_eq!(result.is_error, Some(true));
            assert!(result_text(&result).contains("invalid commit type"));
        }
    }
    assert!(
        receiver.try_recv().is_err(),
        "an invalid type reports no git event"
    );

    // A message-level validation error is a tool error result and
    // reports a failure event.
    let result = client
        .call_tool(
            CallToolRequestParams::new("git_commit").with_arguments(commit_arguments(
                "feat",
                "Invalid body",
                "   ",
            )),
        )
        .await
        .expect("tool call succeeds");
    assert_eq!(result.is_error, Some(true));
    assert!(result_text(&result).contains("commit body must not be empty"));

    let event = receiver.recv().await.expect("a git event arrives");
    assert_git_finished(event, "git_commit", false);

    // Nothing was committed: the repository still has no HEAD.
    let log = git(&["rev-list", "--count", "HEAD"], &directory);
    assert!(!log.status.success(), "the repository has no commits");
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}

#[tokio::test]
async fn the_git_status_tool_reports_the_workspace_state() {
    let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
    let directory = temp_git_repo("git-status");
    let server = git_tools::read::serve(
        events,
        Directory::new(directory.clone()).expect("the temp repo is a directory"),
    )
    .await
    .expect("server starts");

    let client = connect(&server.url).await;
    let result = client
        .call_tool(CallToolRequestParams::new("git_status"))
        .await
        .expect("tool call succeeds");
    assert_eq!(result.is_error, Some(false));
    assert!(result_text(&result).is_empty());

    fs::write(directory.join("new.txt"), "content").expect("write file");
    let result = client
        .call_tool(CallToolRequestParams::new("git_status"))
        .await
        .expect("tool call succeeds");
    assert!(result_text(&result).contains("new.txt"));
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}
