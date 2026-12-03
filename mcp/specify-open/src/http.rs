//! The Streamable HTTP transport: an in-process MCP service on an
//! ephemeral loopback port, with the connection's lifecycle logged.
//!
//! The transport lives once, in the `transport` crate; this module
//! re-exports it under the crate's `http` name.

pub use transport::{RunningServer, serve};
