//! The `fs_replace_line` tool: a single line replaced with new text,
//! negative numbers counting from the end like `tail`.

use super::WriteServer;
use crate::line_address::{JoinLines, LineAddress};
use crate::render::{context_range, empty_file_notice, render_excerpt};
use crate::workspace_path::{UnresolvedPath, not_found_or_io};

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{tool, tool_router};

use std::io::Write;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ReplaceLineInput {
    path: UnresolvedPath,
    /// 1-indexed line to replace; negative numbers count from the end
    /// of the file (-1 = last line), like `tail`
    line: i64,
    /// Text replacing the line. Must not be empty — use
    /// `fs_remove_lines` to delete a line instead.
    new_str: String,
}

#[tool_router(router = replace_line_tool_router, vis = "pub(super)")]
impl WriteServer {
    #[tool(
        description = "Replace a single line with new text (negative counts from the end, like tail)",
        annotations(
            title = "Replace Line",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    fn fs_replace_line(
        &self,
        Parameters(input): Parameters<ReplaceLineInput>,
    ) -> Result<CallToolResult, McpError> {
        if input.new_str.contains(['\n', '\r']) {
            return Err(McpError::invalid_params(
                "new_str must contain exactly one line",
                None,
            ));
        }

        if input.new_str.is_empty() {
            return Err(McpError::invalid_params(
                "new_str must not be empty; use fs_remove_lines to delete a line",
                None,
            ));
        }

        let path = input
            .path
            .resolve(&self.workspace.root, &self.workspace.ignore)?;
        let content = path
            .read_to_string()
            .map_err(|e| not_found_or_io(&path, e))?;

        let mut lines: Vec<&str> = content.lines().collect();
        let resolved = LineAddress::new(input.line)
            .resolve(lines.len())
            .map_err(|msg| McpError::invalid_params(msg, None))?;
        // A single element, not `new_str.lines()`: `new_str` may itself
        // contain raw newlines, which `join` preserves verbatim either
        // way — splitting it first would only cost an allocation.
        let splice_start = resolved
            .checked_sub(1)
            .expect("a resolved line is at least 1");
        lines.splice(splice_start..resolved, [input.new_str.as_str()]);
        let updated = lines.rejoin(&content);

        let write = path.into_write_buffer()?;
        write
            .open()
            .and_then(|mut file| file.write_all(updated.as_bytes()))
            .map_err(|e| McpError::internal_error(format!("{write}: {e}"), None))?;

        let touched = input.new_str.lines().count();
        let updated_lines: Vec<&str> = updated.lines().collect();
        let text = if updated_lines.is_empty() {
            empty_file_notice("Edited ", &write)
        } else {
            let (ctx_start, ctx_end) = context_range(resolved, touched, updated_lines.len());
            render_excerpt("Edited ", &write, &updated_lines, ctx_start, ctx_end)
        };
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::write_server;
    use assert_fs::TempDir;
    use rmcp::model::ErrorCode;
    use std::assert_matches;
    use std::fs;

    #[test]
    fn replaces_single_line() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_replace_line(Parameters(ReplaceLineInput {
                path: UnresolvedPath::new("f.txt"),
                line: 2,
                new_str: "x".into(),
            }))
            .expect("the replacement succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nx\nc\n");
    }

    #[test]
    fn new_str_with_embedded_newline_is_rejected() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_replace_line(Parameters(ReplaceLineInput {
            path: UnresolvedPath::new("f.txt"),
            line: 2,
            new_str: "x\ny".into(),
        }));
        assert_matches!(result, Err(McpError { code, .. }) if code == ErrorCode::INVALID_PARAMS);
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nb\nc\n");
    }

    #[test]
    fn negative_line_counts_from_end() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_replace_line(Parameters(ReplaceLineInput {
                path: UnresolvedPath::new("f.txt"),
                line: -1,
                new_str: "x".into(),
            }))
            .expect("the replacement succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nb\nx\n");
    }

    #[test]
    fn empty_new_str_is_rejected() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_replace_line(Parameters(ReplaceLineInput {
            path: UnresolvedPath::new("f.txt"),
            line: 2,
            new_str: String::new(),
        }));
        assert_matches!(result, Err(McpError { code, .. }) if code == ErrorCode::INVALID_PARAMS);
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nb\nc\n");
    }

    #[test]
    fn out_of_range_is_rejected() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_replace_line(Parameters(ReplaceLineInput {
            path: UnresolvedPath::new("f.txt"),
            line: 5,
            new_str: "x".into(),
        }));
        assert_matches!(result, Err(McpError { code, .. }) if code == ErrorCode::INVALID_PARAMS);
    }
}
