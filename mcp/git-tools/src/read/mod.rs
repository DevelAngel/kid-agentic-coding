//! The read server: a repository's Git state, read-only.
//!
//! Every tool here is read-only — a session may be given this server
//! without any write policy consideration, because there is nothing
//! to approve: `git_status` shows the working tree's state and
//! `git_diff` shows its changes, both in the directory the server is
//! bound to, and both fail when that directory is not a Git
//! repository. Each tool's outcome is reported over the
//! [`tokio::sync::mpsc`] channel the caller supplies; the caller
//! decides what the fact is for — the runner routes a fix session's
//! facts by repository, a session that owns no fix drains its own
//! channel.
//!
//! The server is bound to the directory the caller validated: the
//! tools run `git` in that directory without re-checking it.
//! [`serve`] starts it over Streamable HTTP on an ephemeral loopback
//! port.

use crate::http::{self, RunningServer};
use crate::{Directory, ToolFinished, ToolName, command_result};

use rmcp::handler::server::tool::ToolRouter;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData as McpError, RoleServer, ServerHandler, tool, tool_router};
use tokio::sync::mpsc;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "git-read-tools";

/// The read-only git tools server, bound to a validated directory.
#[derive(Clone)]
pub struct GitReadServer {
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl GitReadServer {
    /// Creates the read server for `workspace`, reporting tool
    /// outcomes to `events`.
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

    /// Reports a tool outcome to the workflow runner.
    async fn report(&self, tool: ToolName, success: bool) {
        crate::report_finished(&self.events, &self.workspace, tool, success, None).await;
    }
}

/// Serves the git read tools over Streamable HTTP on an ephemeral
/// loopback port, bound to `workspace`.
pub async fn serve(
    events: mpsc::Sender<ToolFinished>,
    workspace: Directory,
) -> anyhow::Result<RunningServer> {
    http::serve(GitReadServer::new(events, workspace)).await
}

#[tool_router]
impl GitReadServer {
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
}

impl ServerHandler for GitReadServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("kid-agentic-coding-git-read", env!("CARGO_PKG_VERSION"))
                .with_title("Git Read Tools"),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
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
                    "the git read tool call failed"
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{assert_git_finished, temp_directory, temp_git_repo};
    use std::collections::HashSet;
    use std::fs;

    #[test]
    fn the_read_server_exposes_exactly_the_read_tools() {
        let (events, _receiver) = mpsc::channel::<ToolFinished>(8);
        let directory = temp_git_repo("read-tools");
        let server = GitReadServer::new(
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
            HashSet::from(["git_status".to_owned(), "git_diff".to_owned()])
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn the_git_read_tools_report_success_events() {
        let directory = temp_git_repo("read-events");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitReadServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp repo is a directory"),
        );

        let result = server.git_status().await.expect("the status succeeds");
        assert!(!result.is_error.unwrap_or(true));
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_status", true);

        let result = server.git_diff().await.expect("the diff succeeds");
        assert!(!result.is_error.unwrap_or(true));
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_diff", true);
        let _ = fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn the_git_read_tools_report_failure_events_outside_a_git_repository() {
        let directory = temp_directory("not-a-repo");
        let (events, mut receiver) = mpsc::channel::<ToolFinished>(8);
        let server = GitReadServer::new(
            events,
            Directory::new(directory.clone()).expect("the temp directory is a directory"),
        );

        let result = server
            .git_status()
            .await
            .expect_err("git fails outside a repository");
        assert!(result.to_string().contains("not a git repository"));
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_status", false);

        server
            .git_diff()
            .await
            .expect_err("git fails outside a repository");
        let event = receiver.recv().await.expect("a git event arrives");
        assert_git_finished(event, "git_diff", false);
        let _ = fs::remove_dir_all(directory);
    }
}
