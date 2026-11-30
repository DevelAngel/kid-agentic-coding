//! The Streamable HTTP transport: an in-process MCP service on an
//! ephemeral loopback port.

use std::sync::Arc;

use rmcp::handler::server::ServerHandler;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::task::AbortHandle;

/// A running in-process MCP server.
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

/// Serves `server` over Streamable HTTP on an ephemeral loopback port.
pub async fn serve<S>(server: S) -> anyhow::Result<RunningServer>
where
    S: ServerHandler + Clone + Send + Sync + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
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
