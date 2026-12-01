//! The `fs_view` tool: a file's contents as numbered lines, optionally
//! a line range, or a directory's entries.

use super::ReadServer;
use crate::render::{empty_file_notice, render_excerpt};
use crate::workspace_path::{UnresolvedPath, not_found_or_io};

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{tool, tool_router};

#[derive(Debug, Deserialize, JsonSchema)]
struct ViewInput {
    /// Path to a file or directory, relative or absolute (resolved against the workspace root)
    pub path: UnresolvedPath,
    /// Optional 1-indexed inclusive line range, e.g. [1, 50]. Only valid for files.
    #[serde(default)]
    pub view_range: Option<[usize; 2]>,
}

#[tool_router(router = view_tool_router, vis = "pub(super)")]
impl ReadServer {
    #[tool(
        description = "View a file's contents (numbered lines, optionally a line range) or list a directory's entries",
        annotations(
            title = "View File or Dir",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    fn fs_view(
        &self,
        Parameters(input): Parameters<ViewInput>,
    ) -> Result<CallToolResult, McpError> {
        let path = input
            .path
            .resolve(&self.workspace.root, &self.workspace.ignore)?;
        let metadata = path.metadata().map_err(|e| not_found_or_io(&path, e))?;

        if metadata.is_dir() {
            if input.view_range.is_some() {
                return Err(McpError::invalid_params(
                    "view_range is only valid for files",
                    None,
                ));
            }
            return Ok(CallToolResult::success(vec![ContentBlock::text(
                list_directory(&path)?,
            )]));
        }

        let content = path
            .read_to_string()
            .map_err(|e| McpError::internal_error(format!("{path}: {e}"), None))?;
        let text = render_view(&path, &content, input.view_range)?;
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }
}

fn render_view(
    path: &crate::workspace_path::WorkspacePath,
    content: &str,
    view_range: Option<[usize; 2]>,
) -> Result<String, McpError> {
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        if let Some([start, end]) = view_range {
            return Err(McpError::invalid_params(
                format!("invalid view_range [{start}, {end}] for an empty file"),
                None,
            ));
        }
        return Ok(empty_file_notice("", path));
    }

    let (start, end) = match view_range {
        Some([start, end]) => {
            if start == 0 || start > lines.len() || end < start {
                return Err(McpError::invalid_params(
                    format!(
                        "invalid view_range [{start}, {end}] for a {}-line file",
                        lines.len()
                    ),
                    None,
                ));
            }
            (start, end.min(lines.len()))
        }
        None => (1, lines.len()),
    };

    Ok(render_excerpt("", path, &lines, start, end))
}

fn list_directory(path: &crate::workspace_path::WorkspacePath) -> Result<String, McpError> {
    let mut entries: Vec<String> = path
        .read_dir()
        .map_err(|e| McpError::internal_error(format!("{path}: {e}"), None))?
        .filter_map(|entry| entry.ok())
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.path().is_dir() {
                format!("{name}/")
            } else {
                name
            }
        })
        .collect();
    entries.sort();
    Ok(entries.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::read_server;
    use assert_fs::TempDir;
    use std::fs;

    fn view_text(server: &ReadServer, path: &str, view_range: Option<[usize; 2]>) -> String {
        let result = server
            .fs_view(Parameters(ViewInput {
                path: UnresolvedPath::new(path),
                view_range,
            }))
            .expect("the view succeeds");
        match &result.content[0] {
            ContentBlock::Text(t) => t.text.clone(),
            _ => panic!("expected text content"),
        }
    }

    #[test]
    fn view_shows_a_file_with_numbered_lines() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\n").expect("seed the file");
        let server = read_server(dir.path());

        assert_eq!(
            view_text(&server, "f.txt", None),
            "f.txt, lines 1-2:\n     1\ta\n     2\tb\n"
        );
    }

    #[test]
    fn view_honors_a_line_range() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\nb\nc\n").expect("seed the file");
        let server = read_server(dir.path());

        assert_eq!(
            view_text(&server, "f.txt", Some([2, 3])),
            "f.txt, lines 2-3:\n     2\tb\n     3\tc\n"
        );
    }

    #[test]
    fn view_lists_a_directory_with_trailing_slashes_for_dirs() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("b.txt"), "").expect("seed the file");
        fs::create_dir(dir.path().join("a-dir")).expect("create the directory");
        let server = read_server(dir.path());

        assert_eq!(view_text(&server, ".", None), "a-dir/\nb.txt");
    }

    #[test]
    fn view_rejects_a_range_on_a_directory() {
        let dir = TempDir::new().expect("a temp directory");
        fs::create_dir(dir.path().join("sub")).expect("create the directory");
        let server = read_server(dir.path());

        let result = server.fs_view(Parameters(ViewInput {
            path: UnresolvedPath::new("sub"),
            view_range: Some([1, 2]),
        }));
        assert!(result.is_err());
    }

    #[test]
    fn view_reports_an_empty_file() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("empty.txt"), "").expect("seed the file");
        let server = read_server(dir.path());

        assert_eq!(
            view_text(&server, "empty.txt", None),
            "empty.txt: file is empty\n"
        );
    }

    #[test]
    fn view_rejects_an_out_of_range_range() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "a\n").expect("seed the file");
        let server = read_server(dir.path());

        let result = server.fs_view(Parameters(ViewInput {
            path: UnresolvedPath::new("f.txt"),
            view_range: Some([3, 5]),
        }));
        assert!(result.is_err());
    }

    #[test]
    fn view_reports_a_missing_file_as_not_found() {
        let dir = TempDir::new().expect("a temp directory");
        let server = read_server(dir.path());

        let result = server.fs_view(Parameters(ViewInput {
            path: UnresolvedPath::new("absent.txt"),
            view_range: None,
        }));
        let error = result.expect_err("the view fails");
        assert!(error.to_string().contains("no such file or directory"));
    }
}
