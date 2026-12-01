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
//! validated (a [`Directory`]). Every path a tool receives, relative
//! or absolute, is resolved against that root and rejected if it would
//! escape it or name an ignored entry — see [`IgnorePattern`]. A
//! [`serve`] function starts each server over Streamable HTTP on an
//! ephemeral loopback port, the same transport every session-bound
//! server in this workspace uses.

mod http;
mod line_address;
mod render;
mod workspace_path;

pub mod read;
pub mod write;

pub use http::RunningServer;
pub use workspace_path::IgnorePattern;

use paths::Directory;
use std::path::PathBuf;

/// The workspace both servers are bound to.
///
/// The caller validates the directory once ([`Directory`]) and passes
/// the ignore list it wants honored; every tool resolves the paths it
/// receives against the root and refuses everything outside it or
/// under an ignored name.
#[derive(Clone, Debug)]
pub struct Workspace {
    /// The canonicalized workspace root: the base every tool resolves
    /// its paths against.
    pub(crate) root: PathBuf,
    /// The glob patterns treated as nonexistent by every tool — not
    /// just hidden from `fs_tree` and `fs_search`, but unreadable,
    /// unwritable, and invisible everywhere a path is resolved.
    pub(crate) ignore: Vec<IgnorePattern>,
}

impl Workspace {
    /// Binds the servers' sandbox to `directory` under `ignore`.
    ///
    /// The root is canonicalized here, once, so every later path
    /// resolution compares against the real location, not whatever
    /// spelling the caller used.
    pub fn new(directory: Directory, ignore: Vec<IgnorePattern>) -> Result<Self, std::io::Error> {
        let root = directory.as_path().canonicalize()?;
        Ok(Self { root, ignore })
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
}
