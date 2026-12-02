//! The `fs_search` tool: text search across the workspace, exact or
//! fuzzy, honoring the same ignore rules `fs_tree` applies.

mod exact;
mod fuzzy;

use super::ReadServer;
use crate::workspace_path::{UnresolvedPath, WorkspacePath};
use exact::WorkspaceSearch;
use fuzzy::FuzzySearch;

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData as McpError};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{tool, tool_router};

use std::fmt::{self, Display, Formatter};
use std::path::PathBuf;

#[derive(Debug, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
enum SearchMode {
    /// Literal substring match
    Exact {
        /// Case-insensitive match (default: false)
        #[serde(default)]
        case_insensitive: bool,
    },
    /// Approximate, typo-tolerant match ranked by relevance — already
    /// matches case-insensitively unless the query itself contains an
    /// uppercase letter
    Fuzzy,
}

impl Default for SearchMode {
    fn default() -> Self {
        Self::Exact {
            case_insensitive: false,
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
struct SearchInput {
    /// Text to search for
    query: String,
    /// File or directory to search in, relative (resolved against the workspace root) or absolute (used as-is; default: workspace root)
    #[serde(default)]
    path: Option<UnresolvedPath>,
    /// Search mode (default: exact)
    #[serde(default)]
    mode: SearchMode,
}

#[tool_router(router = search_tool_router, vis = "pub(super)")]
impl ReadServer {
    #[tool(
        description = "Search file contents for text. Faster and more precise than reading files to look for text.",
        annotations(
            title = "Search Files",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    fn fs_search(
        &self,
        Parameters(input): Parameters<SearchInput>,
    ) -> Result<CallToolResult, McpError> {
        let root = input
            .path
            .map(|p| self.workspace.resolve(p))
            .transpose()?
            .unwrap_or_else(|| WorkspacePath::root(&self.workspace.root));

        let matches = match input.mode {
            SearchMode::Exact { case_insensitive } => {
                let search = WorkspaceSearch::new(&input.query, case_insensitive)?;
                search.run(&root, &self.workspace.ignore)?
            }
            SearchMode::Fuzzy => {
                let mut search = FuzzySearch::new(&input.query);
                search.run(&root, &self.workspace.ignore)?
            }
        };

        if matches.is_empty() {
            return Ok(CallToolResult::success(vec![ContentBlock::text(
                "no matches found".to_owned(),
            )]));
        }

        let text = matches
            .iter()
            .map(SearchMatch::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }
}

/// One line matching a search query, workspace-relative for display.
pub(crate) struct SearchMatch {
    pub(crate) file: PathBuf,
    pub(crate) line: u64,
    pub(crate) text: String,
}

impl Display for SearchMatch {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.file.display(), self.line, self.text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_fs::TempDir;
    use std::fs;

    fn service_with(dir: &TempDir, ignore: &[&str]) -> ReadServer {
        ReadServer::new(crate::tests::workspace(dir.path(), ignore))
    }

    fn search_text(server: &ReadServer, query: &str, case_insensitive: bool) -> String {
        search_text_mode(server, query, SearchMode::Exact { case_insensitive })
    }

    fn search_text_mode(server: &ReadServer, query: &str, mode: SearchMode) -> String {
        let result = server
            .fs_search(Parameters(SearchInput {
                query: query.to_owned(),
                path: None,
                mode,
            }))
            .expect("the search succeeds");
        match &result.content[0] {
            ContentBlock::Text(t) => t.text.clone(),
            _ => panic!("expected text content"),
        }
    }

    #[test]
    fn finds_match_in_single_file() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "hello world\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(search_text(&server, "world", false), "f.txt:1: hello world");
    }

    #[test]
    fn finds_matches_across_multiple_files() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("a.txt"), "needle here\n").expect("seed the file");
        fs::create_dir(dir.path().join("sub")).expect("create the directory");
        fs::write(dir.path().join("sub/b.txt"), "needle there\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(
            search_text(&server, "needle", false),
            "a.txt:1: needle here\nsub/b.txt:1: needle there"
        );
    }

    #[test]
    fn case_insensitive_flag_controls_matching() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "Hello\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(search_text(&server, "hello", false), "no matches found");
        assert_eq!(search_text(&server, "hello", true), "f.txt:1: Hello");
    }

    #[test]
    fn ignored_paths_are_not_searched() {
        let dir = TempDir::new().expect("a temp directory");
        fs::create_dir(dir.path().join("target")).expect("create the directory");
        fs::write(dir.path().join("target/out.txt"), "needle\n").expect("seed the file");
        fs::write(dir.path().join("keep.txt"), "needle\n").expect("seed the file");
        let server = service_with(&dir, &["target"]);
        assert_eq!(search_text(&server, "needle", false), "keep.txt:1: needle");
    }

    #[test]
    fn no_match_returns_empty_result_not_error() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "hello\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(search_text(&server, "absent", false), "no matches found");
    }

    #[test]
    fn fuzzy_finds_match_despite_gaps() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "workspace_root\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(
            search_text_mode(&server, "wsroot", SearchMode::Fuzzy),
            "f.txt:1: workspace_root"
        );
    }

    #[test]
    fn fuzzy_ranks_best_match_first() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(
            dir.path().join("f.txt"),
            "search\nresearching everything else\n",
        )
        .expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(
            search_text_mode(&server, "search", SearchMode::Fuzzy),
            "f.txt:1: search\nf.txt:2: researching everything else"
        );
    }

    #[test]
    fn fuzzy_ignores_ignored_paths() {
        let dir = TempDir::new().expect("a temp directory");
        fs::create_dir(dir.path().join("target")).expect("create the directory");
        fs::write(dir.path().join("target/out.txt"), "needle\n").expect("seed the file");
        fs::write(dir.path().join("keep.txt"), "needle\n").expect("seed the file");
        let server = service_with(&dir, &["target"]);
        assert_eq!(
            search_text_mode(&server, "needle", SearchMode::Fuzzy),
            "keep.txt:1: needle"
        );
    }

    #[test]
    fn fuzzy_no_match_returns_empty_result_not_error() {
        let dir = TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("f.txt"), "hello\n").expect("seed the file");
        let server = service_with(&dir, &[]);
        assert_eq!(
            search_text_mode(&server, "zzz", SearchMode::Fuzzy),
            "no matches found"
        );
    }
}
