//! One of a query's files, open: on this machine, elsewhere or in memory. Which of these a name is
//! of, why one does not open, and whether one was written to since.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_plan::plan::TableFile;

use crate::file_version::FileVersion;
use crate::footer::table_file;
use wcol_host::run_native::{RangeRead, Source};

/// A file to open.
#[derive(Clone, Copy)]
pub(crate) struct ToOpen<'a> {
    pub path: &'a Path,
    /// Whether, if it is CSV, it is read as one split ([`Table::uncut`](crate::query::Table::uncut)).
    pub uncut: bool,
}

pub(crate) struct OpenFile {
    /// What planning reads of it.
    pub read: TableFile,
    pub from: Place,
}

/// Where an open file is.
pub(crate) enum Place {
    Here {
        path: PathBuf,
        file: File,
        /// The version that was opened.
        version: FileVersion,
    },
    /// A read of it, but for what is kept of the version that was opened, fails if its server no
    /// longer has that version.
    #[cfg_attr(
        not(any(feature = "remote", feature = "iceberg")),
        expect(dead_code, reason = "only these features open a file elsewhere")
    )]
    Elsewhere(Arc<dyn RemoteVersion>),
    /// In memory, which nothing writes to while it is held.
    Memory(Arc<dyn HeldTable>),
}

/// One version of a file elsewhere.
pub trait RemoteVersion: RangeRead {
    /// What a message calls it.
    fn name(&self) -> String;
    /// What no other bytes have: what is kept of it may be kept under this. Not for a message, as
    /// it may hold a signature.
    fn identity(&self) -> &str;
    fn size(&self) -> u64;
    /// Whether its server, which is asked `until` then, has this version still.
    fn is_current(&self, until: &Until) -> WcolResult<bool>;
    /// The bytes of it that are kept in memory.
    fn held_bytes(&self) -> u64;
    /// [`RangeRead::read_exact_at`], waited for `until` then.
    fn read_until(&self, buf: &mut [u8], offset: u64, until: &Until) -> WcolResult<()>;
}

/// One of a query's files, while it is read.
#[derive(Clone, Copy)]
pub enum Lent<'a> {
    Here(Source<'a>),
    Elsewhere(&'a Arc<dyn RemoteVersion>),
}

impl OpenFile {
    pub fn lent(&self) -> Lent<'_> {
        match &self.from {
            Place::Elsewhere(file) => Lent::Elsewhere(file),
            Place::Here { .. } | Place::Memory(_) => Lent::Here(self.source()),
        }
    }

    pub fn source(&self) -> Source<'_> {
        match &self.from {
            Place::Here { file, .. } => Source::File(file),
            Place::Elsewhere(file) => Source::Remote(&**file),
            Place::Memory(table) => Source::Held(table),
        }
    }

    /// Whether it was written to since it was opened, as far as this machine knows.
    pub fn is_written_to(&self) -> bool {
        match &self.from {
            Place::Here { file, version, .. } => {
                let now = file.metadata().and_then(|file| FileVersion::of(&file));
                !now.is_ok_and(|now| now.same_bytes(version))
            }
            Place::Elsewhere(_) | Place::Memory(_) => false,
        }
    }

    pub fn here(ToOpen { path, uncut }: ToOpen<'_>) -> WcolResult<Self> {
        if is_elsewhere(path) {
            // Without its name, as a URL's query may be a signature.
            let why = "files in S3 and at URLs are read only for a program that asks for them: in \
                       Node.js by `remote: true`, and in Rust by `wcol::remote::Stores`, with the \
                       feature `remote`";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        // Before it is read: a file written to in between is then not current.
        let (file, version) = open_version(path)?;
        let read = table_file(path, &file).map_err(|why| why.context(path.display()))?;
        Ok(Self {
            read: if uncut { read.uncut() } else { read },
            from: Place::Here {
                path: path.into(),
                file,
                version,
            },
        })
    }

    /// The file at `path`, of which a query reads nothing, as `read`.
    #[cfg(feature = "delta")]
    pub fn unread(path: PathBuf, read: TableFile) -> WcolResult<Self> {
        let (file, version) = open_version(&path)?;
        let from = Place::Here {
            path,
            file,
            version,
        };
        Ok(Self { read, from })
    }
}

/// The file at `path`, open, and its version then.
fn open_version(path: &Path) -> WcolResult<(File, FileVersion)> {
    let failed = |err| path_failed(path, err);
    // Asked first: Unix opens a folder as a file, and Windows says of one that access is denied.
    if path.is_dir() {
        return Err(failed(ErrorKind::IsADirectory.into()));
    }
    let file = File::open(path).map_err(failed)?;
    let version = file.metadata().and_then(|file| FileVersion::of(&file));
    Ok((file, version.map_err(failed)?))
}

/// Why nothing was opened or made at `path`, which the user named: their mistake if `err` is of
/// that name or of what they may do there, and otherwise the system's, as where too many files are
/// open, which may pass.
pub fn path_failed(path: &Path, err: io::Error) -> WcolError {
    let class = match err.kind() {
        ErrorKind::NotFound
        | ErrorKind::PermissionDenied
        | ErrorKind::ReadOnlyFilesystem
        | ErrorKind::IsADirectory
        | ErrorKind::NotADirectory
        | ErrorKind::InvalidFilename
        | ErrorKind::InvalidInput => ErrorClass::BadInput,
        // A name in bytes that a file system of text, as macOS's is, does not take, and a link that
        // leads to itself.
        _ if cfg!(unix) && matches!(err.raw_os_error(), Some(libc::EILSEQ | libc::ELOOP)) => {
            ErrorClass::BadInput
        }
        _ => ErrorClass::Retryable,
    };
    WcolError::new(class, err.to_string()).context(path.display())
}

/// The name of a file that is not on this machine, by what its scheme says reads it.
#[cfg_attr(
    not(any(feature = "remote", test)),
    expect(dead_code, reason = "only the `remote` feature opens a file elsewhere")
)]
pub(crate) enum Elsewhere<'a> {
    S3(&'a str),
    Web(&'a str),
}

/// `path` as the name of a file in S3 or at a URL, if it is one, and not of one on this machine.
pub(crate) fn elsewhere(path: &Path) -> Option<Elsewhere<'_>> {
    let name = path.to_str()?;
    let (scheme, _) = name.split_once("://")?;
    let is_any = |of: &[&str]| of.iter().any(|known| scheme.eq_ignore_ascii_case(known));
    if is_any(&["s3", "s3a", "s3n"]) {
        Some(Elsewhere::S3(name))
    } else if is_any(&["https", "http"]) {
        Some(Elsewhere::Web(name))
    } else {
        None
    }
}

/// Whether `path` names a file in S3 or at a URL, and not one on this machine.
pub fn is_elsewhere(path: &Path) -> bool {
    elsewhere(path).is_some()
}

/// Refuse `path`, which an answer is to be written to, if it names a file in S3 or at a URL.
pub fn check_written_here(path: &Path) -> WcolResult<()> {
    if is_elsewhere(path) {
        let why = "answers are written to this machine only, not to S3 or a URL: write it here, \
                   then copy it";
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scheme_says_what_reads_a_file_that_is_elsewhere() {
        let s3 = ["s3://b/k.parquet", "S3A://b/k.parquet", "s3n://b/k.parquet"];
        for name in s3 {
            let found = elsewhere(Path::new(name));
            assert!(matches!(found, Some(Elsewhere::S3(found)) if found == name));
        }
        for name in ["https://h/k.parquet", "HTTP://h/k.parquet"] {
            let found = elsewhere(Path::new(name));
            assert!(matches!(found, Some(Elsewhere::Web(found)) if found == name));
        }
        // A scheme that nothing reads, and a name that only starts as one does, are files here.
        for name in [
            "ftp://h/k.parquet",
            "http/k.parquet",
            "s3.parquet",
            "/a/b.parquet",
        ] {
            assert!(!is_elsewhere(Path::new(name)), "{name}");
        }
    }
}
