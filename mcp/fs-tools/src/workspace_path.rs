//! No tool may *write* a path outside the workspace root, and no tool
//! may touch a path under an ignored name. [`UnresolvedPath`] is
//! unchecked client input; [`WorkspacePath`] is proof the path
//! resolved; [`WriteBuffer`] additionally proves the path is inside
//! the workspace and meant for writing.

use glob::{Pattern, PatternError};
use rmcp::model::ErrorData as McpError;
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;

use std::ffi::OsStr;
use std::fmt::{self, Display, Formatter};
use std::fs::{self, File, Metadata, OpenOptions, ReadDir};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;

/// A single ignore entry: a glob pattern, optionally anchored to the
/// workspace's top level with a leading `/`.
#[derive(Clone, Debug)]
pub struct IgnorePattern {
    /// `true` if the pattern had a leading `/`: matched only against a
    /// path's first component.
    anchored: bool,
    glob: Pattern,
}

impl IgnorePattern {
    /// Checks a single directory entry's name at `depth` (0 = direct
    /// child of the root); an anchored pattern only matches at depth 0.
    pub(crate) fn matches_name_at_depth(&self, name: &str, depth: usize) -> bool {
        if self.anchored && depth != 0 {
            return false;
        }
        self.glob.matches(name)
    }

    fn matches(&self, relative: &Path) -> bool {
        let mut components = relative
            .components()
            .map(|c| c.as_os_str().to_string_lossy());
        if self.anchored {
            components.next().is_some_and(|c| self.glob.matches(&c))
        } else {
            components.any(|c| self.glob.matches(&c))
        }
    }
}

impl Display for IgnorePattern {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.anchored {
            write!(f, "/")?;
        }
        write!(f, "{}", self.glob.as_str())
    }
}

impl FromStr for IgnorePattern {
    type Err = PatternError;

    fn from_str(pattern: &str) -> Result<Self, Self::Err> {
        let (anchored, pattern) = match pattern.strip_prefix('/') {
            Some(rest) => (true, rest),
            None => (false, pattern),
        };
        let glob = Pattern::new(pattern)?;
        Ok(Self { anchored, glob })
    }
}

/// A path exactly as a tool received it over the wire: unchecked.
/// [`resolve`](UnresolvedPath::resolve) is the only way to validate it.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct UnresolvedPath(PathBuf); // AI: Never make the PathBuf pub!

impl UnresolvedPath {
    #[cfg(test)]
    pub fn new(unresolved: impl Into<PathBuf>) -> Self {
        Self(unresolved.into())
    }

    /// Checks this path against `workspace_root`, `ignore` and
    /// `read_deny`.
    pub fn resolve(
        self,
        workspace_root: &Path,
        ignore: &[IgnorePattern],
        read_deny: &[PathBuf],
    ) -> Result<WorkspacePath, McpError> {
        WorkspacePath::new(self, workspace_root, ignore, read_deny)
    }

    /// Lexically collapses `.` and `..`, without touching the filesystem —
    /// so this also works for paths that don't exist yet (`fs_create`).
    /// Returns `None` if a `..` has nothing left to pop: that means the
    /// path steps above where it started, and silently dropping it (as a
    /// naive stack-based collapse would) would turn a workspace escape
    /// into a path that merely *looks* safe.
    fn normalise(&self) -> Option<PathBuf> {
        let mut out = PathBuf::new();
        for component in self.0.components() {
            match component {
                Component::ParentDir => {
                    if !out.pop() {
                        return None;
                    }
                }
                Component::CurDir => {}
                other => out.push(other.as_os_str()),
            }
        }
        Some(out)
    }
}

/// A path a tool may operate on, not under any ignored name. A *relative*
/// path always lies inside the workspace; an *absolute* path is used as
/// the real filesystem path and may point anywhere — which only the read
/// tools accept (see [`WorkspacePath::into_write_buffer`]). The only way
/// to obtain one is [`WorkspacePath::new`] (or [`UnresolvedPath::resolve`],
/// which just calls it).
#[derive(Debug)]
pub struct WorkspacePath {
    /// Inside the workspace: relative to the workspace root, normalized —
    /// e.g. `notes/todo.md`, never `/abs/...` and never containing `..`.
    /// Outside it (absolute read paths only): the absolute path itself.
    /// Also what [`Display`] shows: the path in the caller's own vocabulary.
    display: PathBuf,
    /// Whether the resolved path lies inside the workspace root. Write
    /// tools refuse paths where this is `false`.
    inside_workspace: bool,
    /// The real filesystem path — `workspace_root` joined with the
    /// relative path, or the absolute path itself — computed once, here.
    absolute: PathBuf,
}

impl WorkspacePath {
    /// `workspace_root` must already be canonicalized (the
    /// [`Workspace`](crate::Workspace) does this once at construction).
    ///
    /// The rules, in order: (1) `..` is resolved lexically, and a
    /// *relative* path is rejected if a `..` has nothing left to pop, no
    /// matter how deep the redirection (`a/../../b` is caught exactly like
    /// `../b`) — relative paths must stay inside the workspace; an
    /// *absolute* path is taken as the real filesystem path and may lie
    /// anywhere; (2) any path component matching an [`IgnorePattern`] in
    /// `ignore` is rejected the same way a nonexistent path would be —
    /// see [`not_found_or_io`] for why. Ignore entries only apply inside
    /// the workspace; they name workspace entries, not arbitrary
    /// filesystem locations.
    ///
    /// Whether the path may be *written* is decided later, by
    /// [`WorkspacePath::into_write_buffer`]: only paths inside the
    /// workspace pass.
    ///
    /// Absolute paths outside the workspace are additionally checked
    /// against `read_deny`: a path equal to or under one of those
    /// entries is rejected the same way an ignored workspace entry
    /// would be — as nonexistent. `read_deny` entries should be
    /// canonicalized (the [`Workspace`](crate::Workspace) does this when
    /// it builds the list).
    ///
    /// Symlinks are deliberately **not** resolved or checked here: no tool
    /// in this crate can create one, so the only way one can exist inside
    /// the workspace is if whoever set the workspace up put it there
    /// themselves — a decision made outside this server, not something a
    /// client can trigger through it.
    pub fn new(
        unresolved: UnresolvedPath,
        workspace_root: &Path,
        ignore: &[IgnorePattern],
        read_deny: &[PathBuf],
    ) -> Result<Self, McpError> {
        // Lexically collapse `.` and `..` in path.
        let unresolved = unresolved
            .normalise()
            .ok_or_else(|| escapes_workspace(&unresolved.0))?;

        // An absolute path names the real filesystem, wherever that
        // leads; a relative one is anchored to the workspace root and
        // (having been `..`-collapsed with nowhere left to pop) cannot
        // leave it.
        let (display, inside_workspace, absolute) = if unresolved.is_absolute() {
            let inside = unresolved.strip_prefix(workspace_root).is_ok();
            let display = if inside {
                unresolved
                    .strip_prefix(workspace_root)
                    .expect("the path is inside the workspace")
                    .to_path_buf()
            } else {
                unresolved.clone()
            };
            (display, inside, unresolved)
        } else {
            let absolute = workspace_root.join(&unresolved);
            (unresolved.clone(), true, absolute)
        };

        // No workspace component may match an ignored pattern. Ignore
        // entries describe the workspace's own tree, so they are simply
        // not consulted for paths outside it.
        if inside_workspace {
            if ignore.iter().any(|pattern| pattern.matches(&display)) {
                return Err(McpError::invalid_params(
                    format!("{}: no such file or directory", display_relative(&display)),
                    None,
                ));
            }
        } else if read_deny.iter().any(|deny| absolute.starts_with(deny)) {
            // Forbidden territory: reported as nonexistent, the same
            // way ignored workspace entries are, so probing for the
            // boundary between "doesn't exist" and "exists but is off
            // limits" learns nothing.
            return Err(McpError::invalid_params(
                format!("{}: no such file or directory", absolute.display()),
                None,
            ));
        }

        Ok(Self {
            display,
            inside_workspace,
            absolute,
        })
    }

    /// The workspace root itself — what `fs_tree`'s `path: None` means.
    /// `display` is empty on purpose; not a general-purpose constructor.
    pub(crate) fn root(workspace_root: &Path) -> Self {
        Self {
            display: PathBuf::new(),
            inside_workspace: true,
            absolute: workspace_root.to_path_buf(),
        }
    }

    pub(crate) fn child<S: AsRef<OsStr> + ?Sized>(&self, name: &S) -> Self {
        Self {
            display: self.display.join(name.as_ref()),
            inside_workspace: self.inside_workspace,
            absolute: self.absolute.join(name.as_ref()),
        }
    }

    pub(crate) fn absolute(&self) -> &Path {
        &self.absolute
    }

    /// Inside the workspace: the workspace-relative path — e.g.
    /// `notes/todo.md`, empty for the workspace root itself. Outside it:
    /// the absolute path, the only vocabulary the caller has for it.
    pub(crate) fn relative(&self) -> &Path {
        &self.display
    }

    pub(crate) fn metadata(&self) -> io::Result<Metadata> {
        fs::metadata(&self.absolute)
    }

    pub(crate) fn read_dir(&self) -> io::Result<ReadDir> {
        fs::read_dir(&self.absolute)
    }

    pub(crate) fn read_to_string(&self) -> io::Result<String> {
        fs::read_to_string(&self.absolute)
    }

    /// The only way to obtain a [`WriteBuffer`]: every write tool goes
    /// through here, so no tool can write without having resolved its
    /// path first — and no tool can write outside the workspace, because
    /// only a path that resolved *inside* it passes.
    pub(crate) fn into_write_buffer(self) -> Result<WriteBuffer, McpError> {
        if !self.inside_workspace {
            return Err(escapes_workspace(&self.absolute));
        }
        Ok(WriteBuffer(self))
    }
}

/// A [`WorkspacePath`] proven ready for writing. Only
/// [`WorkspacePath::into_write_buffer`] produces one.
#[derive(Debug)]
pub struct WriteBuffer(WorkspacePath);

impl WriteBuffer {
    /// Opens the file truncated, creating it and its parent directories as
    /// needed. Returns a plain `std::fs::File` — `std::io::Write` and
    /// friends come straight from the standard library, nothing here
    /// reimplements them; this method only gates which `File` a caller
    /// can ever get.
    pub(crate) fn open(&self) -> io::Result<File> {
        if let Some(parent) = self.0.absolute.parent() {
            fs::create_dir_all(parent)?;
        }
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&self.0.absolute)
    }
}

impl Display for WriteBuffer {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

fn escapes_workspace(unresolved: &Path) -> McpError {
    McpError::invalid_params(
        format!("path escapes the workspace: {}", unresolved.display()),
        None,
    )
}

/// `relative.display()`, except an empty path (the workspace root itself —
/// what `.` normalizes to) reads as `.` instead of the empty string.
fn display_relative(relative: &Path) -> String {
    if relative.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        relative.display().to_string()
    }
}

/// Shows the path the way the caller can refer to it: relative to the
/// workspace for paths inside it, the absolute path for paths outside
/// (read-only). Callers should never see a filesystem layout they
/// didn't ask about.
impl Display for WorkspacePath {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", display_relative(&self.display))
    }
}

/// Turns a `std::io::Error` from an operation on an already-resolved
/// [`WorkspacePath`] into an `McpError`, reporting "not found" the same way
/// whether the path genuinely never existed or was hidden by the ignore
/// list. The two cases are indistinguishable on purpose: a caller probing
/// for the boundary between "doesn't exist" and "exists but is off
/// limits" should learn nothing from the difference, because there isn't
/// meant to be one.
pub(crate) fn not_found_or_io(display_path: impl fmt::Display, e: std::io::Error) -> McpError {
    if e.kind() == std::io::ErrorKind::NotFound {
        McpError::invalid_params(format!("{display_path}: no such file or directory"), None)
    } else {
        McpError::internal_error(format!("{display_path}: {e}"), None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_fs::TempDir;
    use rmcp::model::ErrorCode;
    use std::assert_matches;
    use std::fs;
    use std::io::Write;
    use std::os::unix;

    const EMPTY_IGNORE: &[IgnorePattern] = &[];

    /// Parses each `&str` into an [`IgnorePattern`], panicking on an
    /// invalid glob — fine for tests, where the whole point is that
    /// production code never gets this far with a bad pattern.
    fn ignore_patterns(patterns: &[&str]) -> Vec<IgnorePattern> {
        patterns
            .iter()
            .map(|p| p.parse().expect("a valid test pattern"))
            .collect()
    }

    impl UnresolvedPath {
        fn resolve_relative(unresolved: impl Into<PathBuf>, root: &Path) -> String {
            UnresolvedPath::new(unresolved)
                .resolve(root, EMPTY_IGNORE, &[])
                .expect("the path resolves")
                .to_string()
        }
        fn resolve_workspace(unresolved: impl Into<PathBuf>, root: &Path) -> PathBuf {
            UnresolvedPath::new(unresolved)
                .resolve(root, EMPTY_IGNORE, &[])
                .expect("the path resolves")
                .absolute()
                .to_path_buf()
        }
        fn resolve_workspace_with_ignore(
            unresolved: impl Into<PathBuf>,
            root: &Path,
            ignore: &[IgnorePattern],
        ) -> PathBuf {
            UnresolvedPath::new(unresolved)
                .resolve(root, ignore, &[])
                .expect("the path resolves")
                .absolute()
                .to_path_buf()
        }
        fn resolve_fails(unresolved: impl Into<PathBuf>, root: &Path) -> McpError {
            UnresolvedPath::new(unresolved)
                .resolve(root, EMPTY_IGNORE, &[])
                .expect_err("the path is rejected")
        }
        fn resolve_with_ignore_fails(
            unresolved: impl Into<PathBuf>,
            root: &Path,
            ignore: &[IgnorePattern],
        ) -> McpError {
            UnresolvedPath::new(unresolved)
                .resolve(root, ignore, &[])
                .expect_err("the path is rejected")
        }
        fn resolve_with_deny_fails(
            unresolved: impl Into<PathBuf>,
            root: &Path,
            deny: &[PathBuf],
        ) -> McpError {
            UnresolvedPath::new(unresolved)
                .resolve(root, EMPTY_IGNORE, deny)
                .expect_err("the path is rejected")
        }
    }

    #[test]
    fn relative_path_stays_in_workspace() {
        const UNRESOLVED: &str = "notes/todo.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.path().join(UNRESOLVED)
        );
    }

    #[test]
    fn uses_an_absolute_path_as_the_real_filesystem_path() {
        const UNRESOLVED: &str = "/notes/todo.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            PathBuf::from(UNRESOLVED)
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            UNRESOLVED
        );
    }

    #[test]
    fn uses_a_front_abnormal_absolute_path_as_the_real_path() {
        const UNRESOLVED: &str = "///notes/todo.md";
        const RESOLVED: &str = "/notes/todo.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            PathBuf::from(RESOLVED)
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            RESOLVED
        );
    }

    #[test]
    fn uses_a_mid_abnormal_absolute_path_as_the_real_path() {
        const UNRESOLVED: &str = "/notes///todo.md";
        const RESOLVED: &str = "/notes/todo.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            PathBuf::from(RESOLVED)
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            RESOLVED
        );
    }

    #[test]
    fn resolves_an_absolute_path_inside_the_workspace_to_its_relative_form() {
        let root = TempDir::new().expect("a temp directory");
        let unresolved = root.path().join("notes/todo.md");
        assert_eq!(
            UnresolvedPath::resolve_workspace(&unresolved, root.path()),
            unresolved
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(&unresolved, root.path()),
            "notes/todo.md"
        );
    }

    #[test]
    fn a_read_path_outside_the_workspace_is_allowed() {
        let root = TempDir::new().expect("a temp directory");
        let outside = TempDir::new().expect("a temp directory");
        let unresolved = outside.path().join("elsewhere.txt");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("reading outside the workspace is allowed");
        assert_eq!(path.absolute(), unresolved.as_path());
        assert_eq!(path.relative(), unresolved.as_path());
    }

    #[test]
    fn a_write_outside_the_workspace_is_refused() {
        let root = TempDir::new().expect("a temp directory");
        let outside = TempDir::new().expect("a temp directory");
        let unresolved = outside.path().join("elsewhere.txt");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path itself resolves for reading");
        assert_matches!(
            path.into_write_buffer(),
            Err(McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            })
        );
    }

    #[test]
    fn an_absolute_path_inside_the_workspace_is_writable() {
        let root = TempDir::new().expect("a temp directory");
        let unresolved = root.path().join("notes.md");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path resolves");
        assert_eq!(path.relative(), Path::new("notes.md"));
        path.into_write_buffer()
            .expect("writing inside the workspace is allowed");
    }

    #[test]
    fn ignore_entries_do_not_apply_outside_the_workspace() {
        let ignore = ignore_patterns(&["secret"]);
        let root = TempDir::new().expect("a temp directory");
        let outside = TempDir::new().expect("a temp directory");
        let unresolved = outside.path().join("secret.txt");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), &ignore, &[])
            .expect("ignore entries only name workspace entries");
        assert_eq!(path.absolute(), unresolved.as_path());
    }

    #[test]
    fn a_read_path_under_a_denied_directory_is_rejected() {
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        let unresolved = forbidden.path().join("credentials.toml");
        assert_matches!(
            UnresolvedPath::resolve_with_deny_fails(&unresolved, root.path(), &deny),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn a_denied_directory_itself_is_rejected() {
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        assert_matches!(
            UnresolvedPath::resolve_with_deny_fails(forbidden.path(), root.path(), &deny),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn a_denied_file_itself_is_rejected() {
        // The deny list holds paths, not just directories — `~/.netrc`
        // is a plain file, and reading it is exactly what must fail.
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let netrc = forbidden.path().join(".netrc");
        fs::write(&netrc, "machine example.com login me password hunter2")
            .expect("create the denied file");
        let deny = vec![netrc.canonicalize().expect("the denied file canonicalizes")];
        assert_matches!(
            UnresolvedPath::resolve_with_deny_fails(&netrc, root.path(), &deny),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn a_read_denial_is_reported_as_not_found() {
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        let error = UnresolvedPath::resolve_with_deny_fails(forbidden.path(), root.path(), &deny);
        assert!(error.to_string().contains("no such file or directory"));
    }

    #[test]
    fn the_read_deny_list_does_not_affect_paths_inside_the_workspace() {
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        let unresolved = root.path().join("notes.md");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &deny)
            .expect("the workspace is not forbidden territory");
        assert_eq!(path.absolute(), unresolved.as_path());
    }

    #[test]
    fn dotdot_cannot_spring_out_of_a_denied_directory() {
        // `/forbidden/sub/../secret` collapses to `/forbidden/secret`
        // before the deny check, so a `..` detour does not sneak past it.
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        let unresolved = forbidden.path().join("sub/../secret.txt");
        assert_matches!(
            UnresolvedPath::resolve_with_deny_fails(&unresolved, root.path(), &deny),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn dot_components_do_not_hide_a_denied_path() {
        let root = TempDir::new().expect("a temp directory");
        let forbidden = TempDir::new().expect("a temp directory");
        let deny = vec![
            forbidden
                .path()
                .canonicalize()
                .expect("the forbidden directory canonicalizes"),
        ];
        let unresolved = forbidden.path().join("./secret.txt");
        assert_matches!(
            UnresolvedPath::resolve_with_deny_fails(&unresolved, root.path(), &deny),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn an_absolute_path_outside_the_deny_list_still_resolves() {
        let root = TempDir::new().expect("a temp directory");
        let outside = TempDir::new().expect("a temp directory");
        let denied = outside.path().join(".config");
        fs::create_dir(&denied).expect("create the denied directory");
        let deny = vec![
            denied
                .canonicalize()
                .expect("the denied directory canonicalizes"),
        ];
        // A sibling directory that merely *looks* similar is readable.
        let unresolved = outside.path().join(".config-backup/notes.txt");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &deny)
            .expect("a sibling of a denied directory is not denied");
        assert_eq!(path.absolute(), unresolved.as_path());
    }

    #[test]
    fn an_absolute_path_inside_the_workspace_collapses_dotdot() {
        let root = TempDir::new().expect("a temp directory");
        let unresolved = root.path().join("notes/../src/main.rs");
        let path = UnresolvedPath::new(&unresolved)
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path resolves");
        assert_eq!(path.absolute(), root.path().join("src/main.rs"));
        assert_eq!(path.relative(), Path::new("src/main.rs"));
    }

    #[test]
    fn the_absolute_workspace_root_resolves_to_dot() {
        let root = TempDir::new().expect("a temp directory");
        let path = UnresolvedPath::new(root.path())
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the workspace root resolves");
        assert_eq!(path.absolute(), root.path());
        assert!(path.relative().as_os_str().is_empty());
        assert_eq!(path.to_string(), ".");
        path.into_write_buffer()
            .expect("the workspace root is writable");
    }

    #[test]
    fn rejects_dotdot_escape() {
        const UNRESOLVED: &str = "../outside.txt";
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_fails(UNRESOLVED, root.path()),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn rejects_dotdot_that_stays_lexically_inside_but_traverses_out() {
        // "sub/../../escape" has nowhere left to pop for the second `..`,
        // even though the path starts inside the workspace.
        const UNRESOLVED: &str = "sub/../../escape";
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_fails(UNRESOLVED, root.path()),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn allows_dotdot_that_stays_inside() {
        const UNRESOLVED: &str = "sub/../README.md";
        const RESOLVED: &str = "README.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.path().join(RESOLVED)
        );
    }

    #[test]
    fn rejects_ignored_top_level_entry() {
        let unresolved = &PathBuf::from(".git");
        let ignore = ignore_patterns(&[".git"]);
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails(unresolved, root.path(), &ignore),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails(
                unresolved.join("config"),
                root.path(),
                &ignore
            ),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn rejects_path_nested_under_ignored_directory() {
        let unresolved = &PathBuf::from("target/debug/deep/file.txt");
        let ignore = ignore_patterns(&["target"]);
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails(unresolved, root.path(), &ignore),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn allows_entry_not_matching_ignore_list() {
        const UNRESOLVED: &str = "src/main.rs";
        let ignore = ignore_patterns(&["target"]);
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace_with_ignore(UNRESOLVED, root.path(), &ignore),
            root.path().join(UNRESOLVED)
        );
    }

    #[test]
    fn unanchored_glob_pattern_matches_any_depth() {
        let ignore = ignore_patterns(&["*.log"]);
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails("debug.log", root.path(), &ignore),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails(
                "nested/deep/debug.log",
                root.path(),
                &ignore
            ),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn anchored_pattern_only_matches_top_level() {
        let ignore = ignore_patterns(&["/justfile"]);
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails("justfile", root.path(), &ignore),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace_with_ignore("sub/justfile", root.path(), &ignore),
            root.path().join("sub/justfile")
        );
    }

    #[test]
    fn anchored_glob_pattern_matches_top_level_only() {
        let ignore = ignore_patterns(&["/*.log"]);
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_with_ignore_fails("debug.log", root.path(), &ignore),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace_with_ignore("nested/debug.log", root.path(), &ignore),
            root.path().join("nested/debug.log")
        );
    }

    #[test]
    fn invalid_glob_pattern_is_rejected_at_parse_time() {
        assert_matches!("[".parse::<IgnorePattern>(), Err(PatternError { .. }));
    }

    #[test]
    fn anchored_invalid_glob_pattern_is_rejected_at_parse_time() {
        assert_matches!("/[".parse::<IgnorePattern>(), Err(PatternError { .. }));
    }

    #[test]
    fn relative_collapses_dot_and_dotdot() {
        const UNRESOLVED: &str = "a/./b/../c";
        const RESOLVED: &str = "a/c";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.path().join(RESOLVED)
        );
    }

    #[test]
    fn relative_rejects_unresolvable_dotdot() {
        const UNRESOLVED: &str = "../escape";
        let root = TempDir::new().expect("a temp directory");
        assert_matches!(
            UnresolvedPath::resolve_fails(UNRESOLVED, root.path()),
            McpError {
                code: ErrorCode::INVALID_PARAMS,
                ..
            }
        );
    }

    #[test]
    fn display_shows_workspace_relative_input_not_absolute_path() {
        const UNRESOLVED: &str = "notes/todo.md";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            UNRESOLVED
        );
    }

    #[test]
    fn display_of_workspace_root_itself_is_dot() {
        const UNRESOLVED: &str = ".";
        let root = TempDir::new().expect("a temp directory");
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            UNRESOLVED
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.join(UNRESOLVED)
        );
    }

    #[test]
    fn into_write_buffer_yields_a_working_write_buffer() {
        let root = TempDir::new().expect("a temp directory");
        let path = UnresolvedPath::new("notes.md")
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path resolves");
        let write = path.into_write_buffer().expect("the write is allowed");
        write
            .open()
            .expect("the file opens")
            .write_all(b"hello")
            .expect("write");
        assert_eq!(
            fs::read_to_string(root.path().join("notes.md")).expect("read back"),
            "hello"
        );
    }

    #[test]
    fn write_buffer_creates_parent_directories() {
        let root = TempDir::new().expect("a temp directory");
        let path = UnresolvedPath::new("deep/nested/notes.md")
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path resolves");
        let write = path.into_write_buffer().expect("the write is allowed");
        write
            .open()
            .expect("the file opens")
            .write_all(b"hello")
            .expect("write");
        assert_eq!(
            fs::read_to_string(root.path().join("deep/nested/notes.md")).expect("read back"),
            "hello"
        );
    }

    #[test]
    fn write_buffer_truncates_existing_content() {
        let root = TempDir::new().expect("a temp directory");
        fs::write(root.path().join("notes.md"), "old content, much longer").expect("seed the file");
        let path = UnresolvedPath::new("notes.md")
            .resolve(root.path(), EMPTY_IGNORE, &[])
            .expect("the path resolves");
        let write = path.into_write_buffer().expect("the write is allowed");
        write
            .open()
            .expect("the file opens")
            .write_all(b"new")
            .expect("write");
        assert_eq!(
            fs::read_to_string(root.path().join("notes.md")).expect("read back"),
            "new"
        );
    }

    #[cfg_attr(unix, test)]
    fn doesnt_follow_symlink_inside_workspace() {
        const INSIDE_FILE: &str = "secret.txt";
        const UNRESOLVED: &str = "link.txt";
        let root = TempDir::new().expect("a temp directory");
        fs::write(root.path().join(INSIDE_FILE), "top secret").expect("seed the file");
        unix::fs::symlink(root.path().join(INSIDE_FILE), root.path().join(UNRESOLVED))
            .expect("create the symlink");
        assert_eq!(
            fs::read_to_string(root.path().join(UNRESOLVED)).expect("read back"),
            fs::read_to_string(root.path().join(INSIDE_FILE)).expect("read back")
        );

        // Note: The symlink is not visible to the MCP client and
        //       the creation of symlink is not supported (or planned).
        //       Thus, it is okay to handle them as normal files.
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            UNRESOLVED
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.path().join(UNRESOLVED)
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(INSIDE_FILE, root.path()),
            INSIDE_FILE
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace(INSIDE_FILE, root.path()),
            root.path().join(INSIDE_FILE)
        );
    }

    #[cfg_attr(unix, test)]
    fn doesnt_follow_symlink_outside_workspace() {
        const OUTSIDE_FILE: &str = "secret.txt";
        let outside = TempDir::with_prefix("outside-").expect("a temp directory");
        fs::write(outside.path().join(OUTSIDE_FILE), "top secret").expect("seed the file");

        const UNRESOLVED: &str = "link.txt";
        let root = TempDir::with_prefix("workspace-").expect("a temp directory");
        unix::fs::symlink(
            // original
            outside.path().join(OUTSIDE_FILE),
            // link
            root.path().join(UNRESOLVED),
        )
        .expect("create the symlink");
        assert_eq!(
            fs::read_to_string(root.path().join(UNRESOLVED)).expect("read back"),
            fs::read_to_string(outside.path().join(OUTSIDE_FILE)).expect("read back")
        );

        // Note: The symlink is not visible to the MCP client and
        //       the creation of symlink is not supported (or planned).
        //       Thus, it is okay to handle them as normal files.
        assert_eq!(
            UnresolvedPath::resolve_relative(UNRESOLVED, root.path()),
            UNRESOLVED
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace(UNRESOLVED, root.path()),
            root.path().join(UNRESOLVED)
        );
        assert_eq!(
            UnresolvedPath::resolve_relative(outside.path().join(OUTSIDE_FILE), root.path()),
            outside.path().join(OUTSIDE_FILE).display().to_string()
        );
        assert_eq!(
            UnresolvedPath::resolve_workspace(outside.path().join(OUTSIDE_FILE), root.path()),
            outside.path().join(OUTSIDE_FILE)
        );
    }
}
