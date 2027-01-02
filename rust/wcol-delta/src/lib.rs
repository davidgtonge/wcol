//! A Delta Lake table's metadata, without I/O. A table is a folder with a log, `_delta_log`, of
//! numbered commits, each a file of actions as JSON. The host lists the log, [`log`](log()) says
//! which of its files make a version, and once they are read [`Table::read`] gives the table's
//! columns and [`Table::files`] the files that hold its rows, with the rows deleted from each.
//!
//! Writers also save a version whole, as a checkpoint, and may then delete the commits before it. So
//! a version is read from the newest checkpoint that is all there, and the commits since. That is a
//! Parquet file, which this crate does not read: whoever does gives its actions as a commit's. The
//! checkpoints of the feature `v2Checkpoint`, named by a UUID, are refused.
//!
//! What this crate does not know it refuses: a file or a delete it passed over would be a wrong
//! answer.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

use std::fmt;

mod files;
mod log;
mod path;
mod protocol;
mod schema;
mod table;
mod value;
mod vector;

pub use files::DataFile;
pub use log::{commit_name, log, too_large, Checkpoint, Commit, Log, LOG};
pub use table::{FoundBy, Table};
pub use vector::{DeletionVector, Stored};

/// Why a table's metadata could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// It is not what the Delta protocol allows, or it is cut short.
    Malformed(String),
    /// It is valid, and uses what WCOL does not read.
    Unsupported(String),
    /// The table has no such version: `newest` is its last.
    NoVersion { asked: u64, newest: u64 },
}

impl Error {
    fn within(self, place: impl fmt::Display) -> Self {
        match self {
            Self::Malformed(what) => Self::Malformed(format!("{place}: {what}")),
            Self::Unsupported(what) => Self::Unsupported(format!("{place}: {what}")),
            Self::NoVersion { .. } => self,
        }
    }
}

fn malformed(what: impl Into<String>) -> Error {
    Error::Malformed(what.into())
}

fn unsupported(what: impl Into<String>) -> Error {
    Error::Unsupported(what.into())
}

impl From<wcol_iceberg::Error> for Error {
    fn from(error: wcol_iceberg::Error) -> Self {
        match error {
            wcol_iceberg::Error::Malformed(what) => malformed(what),
            wcol_iceberg::Error::Unsupported(what) => Self::Unsupported(what),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(what) => write!(f, "malformed Delta table: {what}"),
            Self::Unsupported(what) => write!(f, "unsupported Delta table: {what}"),
            Self::NoVersion { asked, newest } => {
                write!(
                    f,
                    "the Delta table has no version {asked}: its newest is {newest}"
                )
            }
        }
    }
}

impl std::error::Error for Error {}
