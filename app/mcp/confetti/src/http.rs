//! The Streamable HTTP transport: the confetti server as an in-process
//! HTTP service on an ephemeral loopback port.

use std::sync::Arc;

use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::task::AbortHandle;

use crate::server::ConfettiServer;

/// A running in-process confetti MCP server.
///
/// Dropping it stops the HTTP listener.
#[must_use]
pub struct RunningServer {
    /// The URL agents connect to.
    pub url: String,
    cancel: AbortHandle,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.cancel.abort();
    }
}

/// Serves the confetti tool over Streamable HTTP on an ephemeral loopback
/// port. Each tool invocation calls `hook`.
pub async fn serve(hook: impl Fn() + Send + Sync + 'static) -> anyhow::Result<RunningServer> {
    let hook = Arc::new(hook);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let service = StreamableHttpService::new(
        move || Ok(ConfettiServer::new(hook.clone())),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let app = axum::Router::new().fallback_service(service);
    let handle = tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(RunningServer {
        url,
        cancel: handle.abort_handle(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rmcp::ServiceExt;
    use rmcp::model::CallToolRequestParams;
    use rmcp::transport::StreamableHttpClientTransport;

    use super::*;

    #[tokio::test]
    async fn tool_call_fires_the_hook() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let count = invocations.clone();
        let server = serve(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .await
        .expect("server starts");

        let client =
            ().serve(StreamableHttpClientTransport::from_uri(server.url.clone()))
                .await
                .expect("client connects");
        client
            .call_tool(CallToolRequestParams::new(crate::CONFETTI_TOOL))
            .await
            .expect("tool call succeeds");
        assert_eq!(invocations.load(Ordering::SeqCst), 1);
        client.cancel().await.expect("client cancels");
    }
}
