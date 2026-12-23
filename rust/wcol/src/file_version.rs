//! Which version of a file this is ([`FileVersion`]), for what is kept of it between queries.

use std::fs::Metadata;
use std::io;
use std::time::SystemTime;

/// A file's version. A write changes its size or modification time, and on Unix its change time
/// even when the modification time is set back; there a file renamed over a path is another
/// inode. What is not seen is a write that keeps the size within one tick of the file system's
/// clock, some milliseconds, of the version before it, and on Windows one that keeps the size and
/// sets the time back, as a copy of the same file does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileVersion {
    size: u64,
    modified: SystemTime,
    #[cfg(unix)]
    changed: (i64, i64),
    /// Its device and inode, which are the file's whatever is written to it.
    #[cfg(unix)]
    pub file: (u64, u64),
}

impl FileVersion {
    pub fn of(file: &Metadata) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            size: file.len(),
            modified: file.modified()?,
            #[cfg(unix)]
            changed: (file.ctime(), file.ctime_nsec()),
            #[cfg(unix)]
            file: (file.dev(), file.ino()),
        })
    }

    /// Whether nothing was written to the file between the two. It may have lost its name, which
    /// changes its change time and none of its bytes.
    pub fn same_bytes(&self, other: &Self) -> bool {
        (self.size, self.modified) == (other.size, other.modified)
    }
}
