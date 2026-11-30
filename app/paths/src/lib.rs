//! kid-agentic-coding-paths — validated file-system path types.
//!
//! A [`Directory`] is a [`PathBuf`] that is known to exist and to be a
//! directory. The validation happens exactly once, in
//! [`Directory::new`]: everything that holds a `Directory` — servers,
//! sessions, tools — can rely on the path without checking again.

use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A path that exists and is a directory.
///
/// The only way to obtain one is [`Directory::new`], which validates
/// the path against the file system. Every consumer of a `Directory`
/// is spared the check.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Directory(Arc<PathBuf>);

impl Directory {
    /// Wraps `path` after checking that it exists and is a directory.
    ///
    /// The check happens against the file system as it is now; a
    /// `Directory` says nothing about the path's later fate.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, DirectoryError> {
        let path = path.into();
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_dir() => Ok(Self(Arc::new(path))),
            Ok(_) => Err(DirectoryError::NotADirectory { path }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Err(DirectoryError::NotFound { path })
            }
            Err(error) => Err(DirectoryError::Inaccessible { path, error }),
        }
    }

    /// The validated path.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.0
    }

    /// The validated path, owned.
    #[must_use]
    pub fn into_path_buf(self) -> PathBuf {
        Arc::try_unwrap(self.0).unwrap_or_else(|path| path.as_ref().to_owned())
    }
}

impl AsRef<Path> for Directory {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

impl fmt::Display for Directory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.display().fmt(formatter)
    }
}

/// Why a path is not a [`Directory`].
#[derive(Debug)]
pub enum DirectoryError {
    /// The path does not exist.
    NotFound { path: PathBuf },
    /// The path exists but is not a directory.
    NotADirectory { path: PathBuf },
    /// The path could not be inspected.
    Inaccessible { path: PathBuf, error: io::Error },
}

impl fmt::Display for DirectoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { path } => write!(formatter, "`{}` does not exist", path.display()),
            Self::NotADirectory { path } => {
                write!(formatter, "`{}` is not a directory", path.display())
            }
            Self::Inaccessible { path, error } => write!(
                formatter,
                "`{}` could not be inspected: {error}",
                path.display()
            ),
        }
    }
}

impl Error for DirectoryError {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{env, fs};

    #[test]
    fn an_existing_directory_is_accepted() {
        let temp = env::temp_dir();
        let directory = Directory::new(&temp).expect("the temp directory exists");
        assert_eq!(directory.as_path(), temp);
        assert_eq!(directory.to_string(), temp.display().to_string());
    }

    #[test]
    fn a_missing_path_is_rejected() {
        let error =
            Directory::new("/definitely/not/a/real/path").expect_err("the path is rejected");
        assert!(matches!(error, DirectoryError::NotFound { .. }));
        assert!(error.to_string().contains("does not exist"));
    }

    #[test]
    fn a_file_is_rejected() {
        let path = env::temp_dir().join("kid-agentic-coding-paths-file");
        fs::write(&path, "content").expect("write file");
        let error = Directory::new(&path).expect_err("the path is rejected");
        assert!(matches!(error, DirectoryError::NotADirectory { .. }));
        assert!(error.to_string().contains("is not a directory"));
        fs::remove_file(&path).expect("remove file");
    }

    #[test]
    fn into_path_buf_yields_the_validated_path() {
        let temp = env::temp_dir();
        let directory = Directory::new(&temp).expect("the temp directory exists");
        assert_eq!(directory.into_path_buf(), temp);
    }
}
