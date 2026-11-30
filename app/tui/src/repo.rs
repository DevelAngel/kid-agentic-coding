//! The presentation's repository path type.

use std::path::{Path, PathBuf};

/// A repository directory, as the presentation shows it: relative to
/// the workspace root, or absolute when the repository lies outside
/// it.
///
/// A newtype so an arbitrary `PathBuf` cannot slip in as a tab key or
/// a displayed path: only [`relative_to`](Self::relative_to) derives
/// the presentation path from a real repository root.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RepoPath(PathBuf);

impl RepoPath {
    /// Derives the presentation path of the repository rooted at
    /// `repo`, relative to the workspace root `cwd`; a repository
    /// outside the workspace keeps its absolute path. The workspace
    /// root itself is shown as `.`.
    #[must_use]
    pub fn relative_to(repo: &Path, cwd: &Path) -> Self {
        let relative = repo.strip_prefix(cwd).unwrap_or(repo);
        let path = if relative.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            relative.to_path_buf()
        };
        Self(path)
    }

    /// The path as it is displayed and keyed by.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.0
    }

    /// Builds a presentation path directly; for tests.
    #[cfg(test)]
    pub(crate) fn for_tests(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repo_inside_the_workspace_is_shown_relative_to_it() {
        let repo = RepoPath::relative_to(Path::new("/ws/crates/x"), Path::new("/ws"));

        assert_eq!(repo.as_path(), Path::new("crates/x"));
    }

    #[test]
    fn a_repo_outside_the_workspace_keeps_its_absolute_path() {
        let repo = RepoPath::relative_to(Path::new("/elsewhere/x"), Path::new("/ws"));

        assert_eq!(repo.as_path(), Path::new("/elsewhere/x"));
    }

    #[test]
    fn the_workspace_root_itself_is_shown_as_the_current_directory() {
        let repo = RepoPath::relative_to(Path::new("/ws"), Path::new("/ws"));

        assert_eq!(repo.as_path(), Path::new("."));
    }
}
