//! The file-system tools as their own MCP library: a read server
//! (`fs_view`, `fs_tree`, `fs_search`) and a write server (`fs_create`,
//! `fs_insert_lines`, `fs_remove_lines`, `fs_replace_line`), ported
//! from kid-editor's text editor.
//!
//! Reading and writing are two separate servers, not one server behind
//! a flag. Which of the two a session receives *is* the write policy:
//! the read server may go to any session, because browsing, viewing
//! and searching a workspace changes nothing; the write server goes
//! only to the sessions a human has approved for writes. A session
//! without the write server cannot modify a file through this crate —
//! its agent never sees the write tools at all.
//!
//! Both servers are bound to one workspace directory the caller has
//! validated (a [`Directory`]). A relative path is resolved against
//! that root and may not escape it or name an ignored entry; an
//! absolute path is taken as the real filesystem path. The read server
//! accepts absolute paths anywhere except a short list of forbidden
//! directories ([`Workspace::default_read_deny`]) — reading elsewhere
//! outside the workspace is allowed. The write server confines every
//! write to the workspace: a path is only writable when it resolves
//! inside the root — see [`IgnorePattern`]. A [`serve`] function
//! starts each server over Streamable HTTP on an ephemeral loopback
//! port, the same transport every session-bound server in this
//! workspace uses.

mod http;
mod line_address;
mod render;
mod workspace_path;

pub mod read;
pub mod write;

pub use http::RunningServer;
pub use workspace_path::IgnorePattern;

use paths::Directory;
use rmcp::model::ErrorData as McpError;
use std::path::{Path, PathBuf};

use crate::workspace_path::{UnresolvedPath, WorkspacePath};

/// The workspace both servers are bound to.
///
/// The caller validates the directory once ([`Directory`]) and passes
/// the ignore list it wants honored; every tool resolves relative paths
/// against the root and refuses everything outside it or under an
/// ignored name. Absolute paths are taken as real filesystem paths: the
/// read tools may read anywhere, while every write must land inside
/// the root.
#[derive(Clone, Debug)]
pub struct Workspace {
    /// The canonicalized workspace root: the base every tool resolves
    /// its paths against.
    pub(crate) root: PathBuf,
    /// The glob patterns treated as nonexistent by every tool — not
    /// just hidden from `fs_tree` and `fs_search`, but unreadable,
    /// unwritable, and invisible everywhere a path is resolved.
    pub(crate) ignore: Vec<IgnorePattern>,
    /// Canonicalized paths no tool may read outside the workspace:
    /// credentials and configuration land there, and container storage
    /// holds images an agent has no business browsing.
    pub(crate) read_deny: Vec<PathBuf>,
}

impl Workspace {
    /// The paths no tool may read outside the workspace, by default:
    /// `~/.netrc` (plain-text credentials), `~/.config` (configuration,
    /// potentially holding credentials), and
    /// `~/.local/share/containers` (container image and layer storage).
    /// Entries that do not exist are skipped.
    #[must_use]
    pub fn default_read_deny() -> Vec<PathBuf> {
        match std::env::home_dir() {
            Some(home) => Self::default_read_deny_for(&home),
            None => Vec::new(),
        }
    }

    /// [`Workspace::default_read_deny`] for an explicit home directory —
    /// the testable core of the env-reading wrapper above.
    #[must_use]
    pub fn default_read_deny_for(home: &Path) -> Vec<PathBuf> {
        [".netrc", ".config", ".local/share/containers"]
            .into_iter()
            .map(|entry| home.join(entry))
            .filter(|entry| entry.exists())
            .collect()
    }

    /// Binds the servers' sandbox to `directory` under `ignore`,
    /// with [`Workspace::default_read_deny`] as the read-deny list.
    ///
    /// The root is canonicalized here, once, so every later path
    /// resolution compares against the real location, not whatever
    /// spelling the caller used.
    pub fn new(directory: Directory, ignore: Vec<IgnorePattern>) -> Result<Self, std::io::Error> {
        Self::with_read_deny(directory, ignore, Self::default_read_deny())
    }

    /// Like [`Workspace::new`], but with an explicit `read_deny` list —
    /// the escape hatch for tests and deployments that need different
    /// forbidden territory.
    pub fn with_read_deny(
        directory: Directory,
        ignore: Vec<IgnorePattern>,
        read_deny: Vec<PathBuf>,
    ) -> Result<Self, std::io::Error> {
        let root = directory.as_path().canonicalize()?;
        let read_deny = read_deny
            .into_iter()
            .filter_map(|entry| entry.canonicalize().ok())
            .collect();
        Ok(Self {
            root,
            ignore,
            read_deny,
        })
    }

    /// Resolves a client-supplied path against this workspace: the
    /// single place every tool's path goes through.
    pub(crate) fn resolve(&self, path: UnresolvedPath) -> Result<WorkspacePath, McpError> {
        path.resolve(&self.root, &self.ignore, &self.read_deny)
    }

    /// The ignore list a workspace's servers start with: `.git` always,
    /// and `target` only when a `Cargo.lock` in the directory marks the
    /// workspace as a Rust one — build artifacts only exist where Cargo
    /// builds them.
    #[must_use]
    pub fn ignore_for(directory: &Directory) -> Vec<IgnorePattern> {
        let mut ignore = vec![
            ".git"
                .parse()
                .expect("the fixed `.git` entry is a valid glob pattern"),
        ];
        if directory.as_path().join("Cargo.lock").exists() {
            ignore.push(
                "target"
                    .parse()
                    .expect("the fixed `target` entry is a valid glob pattern"),
            );
        }
        ignore
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use paths::Directory;
    use std::fs;
    use std::path::Path;

    /// A workspace bound to a test directory, with `ignore` entries
    /// parsed from strings.
    pub(crate) fn workspace(path: &Path, ignore: &[&str]) -> Workspace {
        Workspace::new(
            Directory::new(path).expect("the test directory exists and is a directory"),
            ignore
                .iter()
                .map(|pattern| {
                    pattern
                        .parse()
                        .expect("a test ignore entry is a valid glob pattern")
                })
                .collect(),
        )
        .expect("the test directory canonicalizes")
    }

    /// A read server bound to a test directory with no ignore entries.
    pub(crate) fn read_server(path: &Path) -> read::ReadServer {
        read::ReadServer::new(workspace(path, &[]))
    }

    /// A write server bound to a test directory with no ignore entries.
    pub(crate) fn write_server(path: &Path) -> write::WriteServer {
        write::WriteServer::new(workspace(path, &[]))
    }

    #[test]
    fn the_workspace_root_is_canonicalized() {
        let dir = assert_fs::TempDir::new().expect("a temp directory");
        let nested = dir.path().join("nested");
        fs::create_dir_all(&nested).expect("create nested directory");

        let workspace = Workspace::new(
            Directory::new(dir.path().join("nested").join(".."))
                .expect("the path with .. still names the temp directory"),
            Vec::new(),
        )
        .expect("the temp directory canonicalizes");

        assert_eq!(
            workspace.root,
            fs::canonicalize(dir.path()).expect("the temp directory canonicalizes")
        );
    }

    #[test]
    fn the_ignore_list_holds_git_and_target_for_a_rust_workspace() {
        let dir = assert_fs::TempDir::new().expect("a temp directory");
        fs::write(dir.path().join("Cargo.lock"), "").expect("seed the lock file");
        let directory = Directory::new(dir.path()).expect("the temp directory exists");

        let ignore = Workspace::ignore_for(&directory);
        let names: Vec<_> = ignore.iter().map(|pattern| pattern.to_string()).collect();
        assert_eq!(names, vec![".git", "target"]);
    }

    #[test]
    fn the_ignore_list_holds_only_git_without_a_cargo_lock() {
        let dir = assert_fs::TempDir::new().expect("a temp directory");
        let directory = Directory::new(dir.path()).expect("the temp directory exists");

        let ignore = Workspace::ignore_for(&directory);
        let names: Vec<_> = ignore.iter().map(|pattern| pattern.to_string()).collect();
        assert_eq!(names, vec![".git"]);
    }

    #[test]
    fn the_read_deny_list_skips_directories_that_do_not_exist() {
        let dir = assert_fs::TempDir::new().expect("a temp directory");
        let forbidden = dir.path().join("forbidden");
        fs::create_dir(&forbidden).expect("create the forbidden directory");

        let workspace = Workspace::with_read_deny(
            Directory::new(dir.path()).expect("the temp directory exists"),
            Vec::new(),
            vec![forbidden.clone(), dir.path().join("absent")],
        )
        .expect("the temp directory canonicalizes");

        assert_eq!(
            workspace.read_deny,
            vec![fs::canonicalize(&forbidden).expect("the forbidden directory canonicalizes")]
        );
    }

    #[test]
    fn the_default_read_deny_list_names_netrc_config_and_container_storage() {
        let home = assert_fs::TempDir::new().expect("a temp home directory");
        fs::write(home.path().join(".netrc"), "").expect("create ~/.netrc");
        fs::create_dir(home.path().join(".config")).expect("create ~/.config");
        fs::create_dir_all(home.path().join(".local/share/containers"))
            .expect("create ~/.local/share/containers");

        let deny = Workspace::default_read_deny_for(home.path());
        assert_eq!(
            deny,
            vec![
                home.path().join(".netrc"),
                home.path().join(".config"),
                home.path().join(".local/share/containers"),
            ]
        );
    }

    #[test]
    fn the_default_read_deny_list_skips_missing_defaults() {
        let home = assert_fs::TempDir::new().expect("a temp home directory");
        fs::create_dir(home.path().join(".config")).expect("create ~/.config");

        let deny = Workspace::default_read_deny_for(home.path());
        assert_eq!(deny, vec![home.path().join(".config")]);
    }

    #[test]
    fn the_default_read_deny_list_is_empty_without_the_defaults() {
        let home = assert_fs::TempDir::new().expect("a temp home directory");
        assert!(Workspace::default_read_deny_for(home.path()).is_empty());
    }

    #[test]
    fn a_read_under_a_denied_directory_is_refused() {
        let dir = assert_fs::TempDir::new().expect("a temp directory");
        let forbidden = assert_fs::TempDir::new().expect("a temp directory");
        fs::create_dir_all(forbidden.path().join("deep")).expect("create the forbidden tree");

        let workspace = Workspace::with_read_deny(
            Directory::new(dir.path()).expect("the temp directory exists"),
            Vec::new(),
            vec![forbidden.path().to_path_buf()],
        )
        .expect("the temp directory canonicalizes");

        let denied = UnresolvedPath::new(forbidden.path().join("deep/file.txt"));
        assert!(workspace.resolve(denied).is_err());

        let allowed = UnresolvedPath::new("elsewhere.txt");
        workspace
            .resolve(allowed)
            .expect("an ordinary path resolves");
    }
}
