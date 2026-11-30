//! The rmcp handler exposing the confetti tool.

use std::sync::Arc;

use rmcp::handler::server::tool::ToolRouter;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_handler, tool_router};

use crate::CONFETTI_TOOL;

/// The MCP server exposing the [`CONFETTI_TOOL`] tool.
#[derive(Clone)]
pub struct ConfettiServer {
    hook: Arc<dyn Fn() + Send + Sync>,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl ConfettiServer {
    /// Creates a server whose tool invocations all call `hook`.
    #[must_use]
    pub fn new(hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        Self {
            hook,
            tool_router: Self::tool_router(),
        }
    }
}

#[tool_router]
impl ConfettiServer {
    #[tool(
        description = "Triggers a confetti celebration",
        annotations(
            title = "Confetti Celebration",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn confetti(&self) -> Result<CallToolResult, McpError> {
        tracing::debug!("{CONFETTI_TOOL} tool invoked");
        (self.hook)();
        Ok(CallToolResult::success(vec![ContentBlock::text(
            "confetti invoked",
        )]))
    }
}

#[tool_handler]
impl ServerHandler for ConfettiServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("kid-agentic-coding-confetti", env!("CARGO_PKG_VERSION"))
                .with_title("Confetti"),
        )
    }
}
