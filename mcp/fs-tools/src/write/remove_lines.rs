//! The `fs_remove_lines` tool: a line range removed, negative numbers
//! counting from the end like `tail`.

use super::WriteServer;
use crate::line_address::{JoinLines, LineRange};
use crate::render::{context_range, empty_file_notice, render_excerpt};
use crate::workspace_path::{UnresolvedPath, not_found_or_io};

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{tool, tool_router};

use std::io::Write;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RemoveLinesInput {
    path: UnresolvedPath,
    /// 1-indexed, inclusive start of the range to remove; negative
    /// numbers count from the end of the file (-1 = last line), like
    /// `tail`
    start_line: i64,
    /// 1-indexed, inclusive end of the range to remove; same negative
    /// addressing as `start_line`
    end_line: i64,
}

#[tool_router(router = remove_lines_tool_router, vis = "pub(super)")]
impl WriteServer {
    #[tool(
        description = "Remove a line range (negative counts from the end, like tail)",
        annotations(
            title = "Remove Lines",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    fn fs_remove_lines(
        &self,
        Parameters(input): Parameters<RemoveLinesInput>,
    ) -> Result<CallToolResult, McpError> {
        let path = input
            .path
            .resolve(&self.workspace.root, &self.workspace.ignore)?;
        let content = path
            .read_to_string()
            .map_err(|e| not_found_or_io(&path, e))?;

        let mut lines: Vec<&str> = content.lines().collect();
        let (start, end) = LineRange::new(input.start_line, input.end_line)
            .resolve(lines.len())
            .map_err(|msg| McpError::invalid_params(msg, None))?;
        let drain_start = start.checked_sub(1).expect("a resolved line is at least 1");
        lines.drain(drain_start..end);
        let updated = lines.rejoin(&content);

        let write = path.into_write_buffer()?;
        write
            .open()
            .and_then(|mut file| file.write_all(updated.as_bytes()))
            .map_err(|e| McpError::internal_error(format!("{write}: {e}"), None))?;

        let updated_lines: Vec<&str> = updated.lines().collect();
        let text = if updated_lines.is_empty() {
            empty_file_notice("Edited ", &write)
        } else {
            let (ctx_start, ctx_end) = context_range(start, 0, updated_lines.len());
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
    fn removes_single_line() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_remove_lines(Parameters(RemoveLinesInput {
                path: UnresolvedPath::new("f.txt"),
                start_line: 2,
                end_line: 2,
            }))
            .expect("the removal succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nc\n");
    }

    #[test]
    fn removes_range() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\nd\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_remove_lines(Parameters(RemoveLinesInput {
                path: UnresolvedPath::new("f.txt"),
                start_line: 2,
                end_line: 3,
            }))
            .expect("the removal succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nd\n");
    }

    #[test]
    fn negative_end_counts_from_end() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\nd\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_remove_lines(Parameters(RemoveLinesInput {
                path: UnresolvedPath::new("f.txt"),
                start_line: 2,
                end_line: -1,
            }))
            .expect("the removal succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\n");
    }

    #[test]
    fn removing_all_lines_leaves_empty_file() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\n").expect("seed the file");
        let server = write_server(dir.path());
        server
            .fs_remove_lines(Parameters(RemoveLinesInput {
                path: UnresolvedPath::new("f.txt"),
                start_line: 1,
                end_line: -1,
            }))
            .expect("the removal succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "");
    }

    #[test]
    fn inverted_range_is_rejected() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_remove_lines(Parameters(RemoveLinesInput {
            path: UnresolvedPath::new("f.txt"),
            start_line: 3,
            end_line: 1,
        }));
        assert_matches!(result, Err(McpError { code, .. }) if code == ErrorCode::INVALID_PARAMS);
    }

    #[test]
    fn out_of_range_is_rejected() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_remove_lines(Parameters(RemoveLinesInput {
            path: UnresolvedPath::new("f.txt"),
            start_line: 1,
            end_line: 5,
        }));
        assert_matches!(result, Err(McpError { code, .. }) if code == ErrorCode::INVALID_PARAMS);
    }
}
