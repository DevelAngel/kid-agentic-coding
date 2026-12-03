//! The Streamable HTTP transport: the confetti server as an in-process
//! HTTP service on an ephemeral loopback port, with the connection's
//! lifecycle logged.

use std::sync::Arc;

pub use transport::RunningServer;

use crate::server::ConfettiServer;

/// Serves the confetti tool over Streamable HTTP on an ephemeral loopback
/// port. Each tool invocation calls `hook`.
pub async fn serve(hook: impl Fn() + Send + Sync + 'static) -> anyhow::Result<RunningServer> {
    transport::serve(ConfettiServer::new(Arc::new(hook))).await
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
