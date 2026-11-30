//! The confetti MCP server as a library.
//!
//! Exposes a single [`CONFETTI_TOOL`] that, when invoked, fires a
//! caller-supplied hook. Two transports are provided:
//!
//! - [`acp::server`] — an ACP MCP server for agents that support
//!   MCP-over-ACP, attached to a session.
//! - [`http::serve`] — an in-process Streamable HTTP MCP server on an
//!   ephemeral loopback port, for agents that connect over HTTP.
//!
//! The server emits nothing itself: the hook decides what a tool call
//! means (for example, an event over a channel for the UI).

pub mod acp;
pub mod http;

mod server;

/// The name of the tool exposed by the server.
pub const CONFETTI_TOOL: &str = "confetti";

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "confetti-tools";
