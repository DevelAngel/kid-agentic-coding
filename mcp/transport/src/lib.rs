//! The Streamable HTTP transport shared by every MCP server of this
//! workspace: an in-process service on an ephemeral loopback port,
//! with the connection's lifecycle logged.
//!
//! The MCP client is the one party whose connection losses the
//! workflow facts cannot see: a client that loses its connection
//! leaves its sessions running, and the facts keep arriving — or stop
//! arriving, silently. The lifecycle log closes that gap. Every
//! request passes through one middleware that logs, under the
//! server's own URL:
//!
//! - the session's opening: the `initialize` call, with the session
//!   id the server issued;
//! - the session's explicit close: the client's `DELETE`;
//! - the stream's resumption: a `GET` with a `last-event-id`, the
//!   signature of a client that reconnects after a lost connection;
//! - every failed request: the status, the session id, and the
//!   JSON-RPC method it carried — a client addressing a session the
//!   server no longer knows reports its connection loss here.
//!
//! With these lines in the log, a client-side connection loss is
//! diagnosable — and ruleable out — without the client's own reports,
//! which do not surface tool and transport errors reliably.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderName, Method, Request, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use rmcp::handler::server::ServerHandler;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::task::AbortHandle;

/// The header the MCP Streamable HTTP transport carries the session
/// id under.
const SESSION_HEADER: &str = "mcp-session-id";

/// The header a reconnecting client carries the last event it saw, so
/// the server resumes the stream where the connection dropped it.
const LAST_EVENT_ID_HEADER: &str = "last-event-id";

/// The largest request body the connection log reads to name the
/// JSON-RPC method. JSON-RPC messages are small; a body this large is
/// not a method call worth naming, and the request fails with
/// [`StatusCode::PAYLOAD_TOO_LARGE`] instead of passing through.
const METHOD_PROBE_LIMIT: usize = 65_536;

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

/// Serves `server` over Streamable HTTP on an ephemeral loopback port,
/// with the connection's lifecycle logged under the server's own URL.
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
    let app =
        axum::Router::new()
            .fallback_service(service)
            .layer(axum::middleware::from_fn_with_state(
                url.clone(),
                connection_log,
            ));
    let handle = tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(RunningServer {
        url,
        cancel: handle.abort_handle(),
    })
}

/// The JSON-RPC method a request carries, when the transport reads it.
type JsonRpcMethod = Option<String>;

/// Logs the MCP connection's lifecycle around every request.
///
/// The middleware buffers a `POST`'s body to name the JSON-RPC method
/// it carries, passes the request on, and logs the exchange: the
/// session's opening and closing and a reconnecting client's stream
/// resumption at info, every failed request at warn — the lines a
/// lost client connection leaves behind — and everything else at
/// debug.
async fn connection_log(State(url): State<String>, request: Request<Body>, next: Next) -> Response {
    let http_method = request.method().clone();
    let session = header_text(&request, SESSION_HEADER);
    let last_event_id = header_text(&request, LAST_EVENT_ID_HEADER);

    let (jsonrpc, request) = match jsonrpc_method(http_method.clone(), request).await {
        Ok((jsonrpc, request)) => (jsonrpc, request),
        // The body was too large to read: the request does not pass
        // through unreadable — the log carries the failure, the
        // client the status.
        Err(status) => {
            tracing::warn!(
                url,
                http_method = %http_method,
                "an MCP client's request body was too large to read"
            );
            let response = Response::builder()
                .status(status)
                .body(Body::empty())
                .expect("a builder with a valid status and an empty body cannot fail");
            return response;
        }
    };

    let response = next.run(request).await;
    let status = response.status();

    if jsonrpc.as_deref() == Some("initialize") && status.is_success() {
        // The session's opening, with the id the server issued: the
        // first line a connected client leaves.
        let issued = header_text_from_response(&response, SESSION_HEADER);
        tracing::info!(
            url,
            session = issued.as_deref(),
            "an MCP client opened a session (initialize)"
        );
    } else if http_method == Method::DELETE && status.is_success() {
        // The client closed its session itself: the one close the
        // server learns about from the client, not from the teardown.
        tracing::info!(
            url,
            session = session.as_deref(),
            "an MCP client closed its session"
        );
    } else if http_method == Method::GET && last_event_id.is_some() && status.is_success() {
        // The client reconnects after a lost connection and resumes
        // its stream where the drop left it: the connection loss's
        // clearest trace.
        tracing::info!(
            url,
            session = session.as_deref(),
            event = last_event_id.as_deref(),
            "an MCP client resumed its event stream after a reconnect"
        );
    } else if status.is_client_error() || status.is_server_error() {
        // A failed request — most notably one the client addresses to
        // a session the server no longer knows: the trace of a client
        // that lost its connection and talks into the dark.
        tracing::warn!(
            url,
            http_method = %http_method,
            rpc = jsonrpc.as_deref(),
            session = session.as_deref(),
            status = status.as_u16(),
            "an MCP client's request failed"
        );
    } else {
        tracing::debug!(
            url,
            http_method = %http_method,
            rpc = jsonrpc.as_deref(),
            session = session.as_deref(),
            status = status.as_u16(),
            "an MCP client's request passed"
        );
    }
    response
}

/// Names the JSON-RPC method a `POST` carries, buffering its body to
/// read it and rebuilding the request with the buffered body.
///
/// A `GET` carries no body: its method is `None`, and the request
/// passes through untouched. A body larger than
/// [`METHOD_PROBE_LIMIT`] is not read at all; the `Err` carries the
/// status the request fails with.
async fn jsonrpc_method(
    http_method: Method,
    request: Request<Body>,
) -> Result<(JsonRpcMethod, Request<Body>), StatusCode> {
    if http_method != Method::POST {
        return Ok((None, request));
    }
    let (parts, body) = request.into_parts();
    match axum::body::to_bytes(body, METHOD_PROBE_LIMIT).await {
        Ok(bytes) => {
            let jsonrpc = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|message| {
                    message
                        .get("method")
                        .and_then(serde_json::Value::as_str)
                        .map(ToOwned::to_owned)
                });
            Ok((jsonrpc, Request::from_parts(parts, Body::from(bytes))))
        }
        Err(_) => Err(StatusCode::PAYLOAD_TOO_LARGE),
    }
}

/// The request header's text, when it is present and textual.
fn header_text(request: &Request<Body>, name: &str) -> Option<String> {
    let name = HeaderName::from_bytes(name.as_bytes()).ok()?;
    request
        .headers()
        .get(&name)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

/// The response header's text, when it is present and textual.
fn header_text_from_response(response: &Response, name: &str) -> Option<String> {
    let name = HeaderName::from_bytes(name.as_bytes()).ok()?;
    response
        .headers()
        .get(&name)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}
