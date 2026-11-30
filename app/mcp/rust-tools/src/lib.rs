//! The rust workspace tools as their own MCP library: check, lint,
//! and test.
//!
//! The server is bound to a validated directory and runs `cargo` in
//! it without re-checking. The ADE attaches it to a session only when
//! the directory holds a Rust project ([`is_rust_workspace`]).
//!
//! The server attaches to the fix session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use kid_agentic_coding_paths::Directory;
use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::schemars::JsonSchema;
use rmcp::serde::{Deserialize, Serialize};
use rmcp::{ErrorData as McpError, Json, ServerHandler, tool, tool_handler, tool_router};
use std::io::ErrorKind;
use std::path::Path;
use std::process::{Command, Stdio};
use tokio::task;

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "rust-tools";

/// Whether `dir` holds a Rust project: a `Cargo.toml` or `Cargo.lock`
/// is present. The ADE uses this to decide whether to attach the rust
/// tools server to a session.
#[must_use]
pub fn is_rust_workspace(dir: &Path) -> bool {
    dir.join("Cargo.toml").is_file() || dir.join("Cargo.lock").is_file()
}

/// The rust tools server, bound to a validated directory.
#[derive(Clone)]
pub struct RustServer {
    workspace: Directory,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl RustServer {
    /// Creates the server for `workspace`.
    ///
    /// `workspace` must already be validated; the server never checks
    /// it.
    #[must_use]
    pub fn new(workspace: Directory) -> Self {
        Self {
            workspace,
            tool_router: Self::tool_router(),
        }
    }
}

/// Serves the rust tools over Streamable HTTP on an ephemeral loopback
/// port, bound to `workspace`.
pub async fn serve(workspace: Directory) -> anyhow::Result<RunningServer> {
    http::serve(RustServer::new(workspace)).await
}

/// The tools' wire types.
///
/// The schemars `JsonSchema` derives build their schemas through
/// `serde_json::json`; that is generated code, not the hand-written
/// payloads the macro ban targets.
#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod wire {
    use super::*;

    #[derive(Default, Deserialize, JsonSchema)]
    pub(crate) struct RustToolParams {}

    #[derive(Serialize, JsonSchema)]
    pub(crate) struct RustToolResult {
        pub(crate) status: i32,
        pub(crate) stdout: String,
        pub(crate) stderr: String,
    }
}
use wire::{RustToolParams, RustToolResult};

#[derive(Serialize)]
struct RustToolError {
    error: String,
    reason: String,
}

impl RustToolError {
    fn into_json_value(self) -> Option<serde_json::Value> {
        serde_json::to_value(self).ok()
    }
}

#[tool_router]
impl RustServer {
    #[tool(
        description = "Check the whole Rust workspace, including test targets",
        annotations(
            title = "Rust Check",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_check(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(
            self.workspace.as_path(),
            &["check", "--quiet", "--all-targets"],
            "cargo check",
            None,
        )
        .await
    }

    #[tool(
        description = "Run Clippy and report style/correctness issues",
        annotations(
            title = "Rust Lint",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_lint(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(self.workspace.as_path(), &["clippy"], "cargo clippy", None).await
    }

    #[tool(
        description = "Run the full Rust test suite",
        annotations(
            title = "Rust Test",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn rust_test(
        &self,
        _params: Parameters<RustToolParams>,
    ) -> Result<Json<RustToolResult>, McpError> {
        run_cargo(
            self.workspace.as_path(),
            &["nextest", "run", "--cargo-quiet"],
            "cargo nextest",
            Some("cargo-nextest"),
        )
        .await
    }
}

#[tool_handler]
impl ServerHandler for RustServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("kid-agentic-coding-rust", env!("CARGO_PKG_VERSION"))
                .with_title("Rust Tools"),
        )
    }
}

async fn run_cargo(
    workspace: &Path,
    args: &[&str],
    operation: &str,
    missing_dependency: Option<&str>,
) -> Result<Json<RustToolResult>, McpError> {
    let workspace = workspace.to_path_buf();
    let args = args.iter().map(ToString::to_string).collect::<Vec<_>>();
    let output = task::spawn_blocking(move || {
        Command::new("cargo")
            .args(&args)
            .current_dir(workspace)
            .stdin(Stdio::null())
            .output()
    })
    .await
    .map_err(|err| {
        tracing::error!(?err, operation, "cargo task failed");
        McpError::internal_error(
            format!("failed to run {operation}"),
            RustToolError {
                error: format!("failed to run {operation}"),
                reason: err.to_string(),
            }
            .into_json_value(),
        )
    })?;

    let output = output.map_err(|err| {
        tracing::error!(?err, operation, "cargo failed to execute");
        let reason = if err.kind() == ErrorKind::NotFound {
            missing_dependency.map_or_else(
                || err.to_string(),
                |dependency| format!("{dependency} is not installed"),
            )
        } else {
            err.to_string()
        };
        McpError::internal_error(
            format!("failed to execute {operation}"),
            RustToolError {
                error: format!("failed to execute {operation}"),
                reason,
            }
            .into_json_value(),
        )
    })?;

    let status = output.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    Ok(Json(RustToolResult {
        status,
        stdout: stdout.into_owned(),
        stderr: stderr.into_owned(),
    }))
}

#[cfg(test)]
mod tests {
    use super::is_rust_workspace;
    use std::{env, fs, path::PathBuf, process};

    #[test]
    fn is_rust_workspace_detects_a_cargo_manifest() {
        let directory = env::temp_dir().join(format!(
            "kid-agentic-coding-rust-tools-ws-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("create temp directory");
        assert!(!is_rust_workspace(&directory));

        fs::write(directory.join("Cargo.toml"), "[package]\n").expect("write manifest");
        assert!(is_rust_workspace(&directory));

        fs::remove_file(directory.join("Cargo.toml")).expect("remove manifest");
        fs::write(directory.join("Cargo.lock"), "").expect("write lock file");
        assert!(is_rust_workspace(&directory));

        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn is_rust_workspace_is_false_for_a_missing_directory() {
        let missing: PathBuf = env::temp_dir().join(format!(
            "kid-agentic-coding-rust-tools-missing-{}",
            process::id()
        ));
        assert!(!is_rust_workspace(&missing));
    }
}
