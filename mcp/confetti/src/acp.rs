//! The MCP-over-ACP transport: the confetti server as an ACP MCP server.

use agent_client_protocol::mcp_server::McpServer;
use agent_client_protocol::{Agent, NullRun};
use agent_client_protocol_rmcp::rmcp_3::McpServerExt;

use crate::SERVER_NAME;
use crate::server::ConfettiServer;
use std::sync::Arc;

/// Builds the confetti server for agents that support MCP-over-ACP.
///
/// Attach the result to a session with `SessionBuilder::with_mcp_server`;
/// each tool invocation calls `hook`.
#[must_use]
pub fn server(hook: impl Fn() + Send + Sync + 'static) -> McpServer<Agent, NullRun> {
    let hook = Arc::new(hook);
    McpServer::<Agent, _>::from_rmcp(SERVER_NAME, move || ConfettiServer::new(hook.clone()))
}
