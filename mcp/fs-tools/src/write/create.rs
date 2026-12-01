//! The `fs_create` tool: a new file with the given content, refusing
//! to overwrite an existing path.

use super::WriteServer;
use crate::render::{empty_file_notice, render_excerpt};
use crate::workspace_path::UnresolvedPath;

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{tool, tool_router};

use std::io::Write;

#[derive(Debug, Deserialize, JsonSchema)]
struct CreateInput {
    path: UnresolvedPath,
    /// Full file content.
    file_text: String,
}

#[tool_router(router = create_tool_router, vis = "pub(super)")]
impl WriteServer {
    #[tool(
        description = "Create a new file with the given content. Fails if the path already exists",
        annotations(
            title = "Create File",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    fn fs_create(
        &self,
        Parameters(input): Parameters<CreateInput>,
    ) -> Result<CallToolResult, McpError> {
        let path = input
            .path
            .resolve(&self.workspace.root, &self.workspace.ignore)?;
        if path.metadata().is_ok() {
            return Err(McpError::invalid_params(
                format!(
                    "{path}: already exists; use fs_replace_line, fs_insert_lines, or fs_remove_lines to edit it"
                ),
                None,
            ));
        }
        let write = path.into_write_buffer()?;
        write
            .open()
            .and_then(|mut file| file.write_all(input.file_text.as_bytes()))
            .map_err(|e| McpError::internal_error(format!("{write}: {e}"), None))?;

        let lines: Vec<&str> = input.file_text.lines().collect();
        let text = if lines.is_empty() {
            empty_file_notice("Edited ", &write)
        } else {
            render_excerpt("Edited ", &write, &lines, 1, lines.len())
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
    fn creates_new_file() {
        let dir = TempDir::new().expect("a temp directory");
        let server = write_server(dir.path());
        server
            .fs_create(Parameters(CreateInput {
                path: UnresolvedPath::new("f.txt"),
                file_text: "a\nb\n".to_owned(),
            }))
            .expect("the create succeeds");
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "a\nb\n");
    }

    #[test]
    fn refuses_to_overwrite_existing_file() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "original\n").expect("seed the file");
        let server = write_server(dir.path());
        let result = server.fs_create(Parameters(CreateInput {
            path: UnresolvedPath::new("f.txt"),
            file_text: "overwritten\n".to_owned(),
        }));
        assert_matches!(
            result,
            Err(McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            })
        );
        let content = fs::read_to_string(dir.path().join("f.txt")).expect("read back");
        assert_eq!(content, "original\n");
    }

    #[test]
    fn creates_the_report_for_an_empty_file() {
        let dir = TempDir::new().expect("a temp directory");
        let server = write_server(dir.path());
        let result = server
            .fs_create(Parameters(CreateInput {
                path: UnresolvedPath::new("empty.txt"),
                file_text: String::new(),
            }))
            .expect("the create succeeds");
        match &result.content[0] {
            ContentBlock::Text(t) => assert_eq!(t.text, "Edited empty.txt: file is empty\n"),
            _ => panic!("expected text content"),
        }
    }
}
