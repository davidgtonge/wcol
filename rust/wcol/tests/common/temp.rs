//! Scratch files in the system's temporary directory that no test leaves behind.

use std::ops::Deref;
use std::path::{Path, PathBuf};

/// A path in the system's temporary directory, named for this process and `name`. Whatever
/// the test makes there is removed when it drops this: when the test ends, passed or panicked.
pub struct TempPath(PathBuf);

impl TempPath {
    pub fn new(name: &str) -> Self {
        Self(std::env::temp_dir().join(format!("wcol-{}-{name}", std::process::id())))
    }
}

impl Deref for TempPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempPath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
