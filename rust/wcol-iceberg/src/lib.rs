//! An Iceberg table's metadata, without I/O, read and, to append to a table, written
//! ([`append`]). The host reads three kinds of file, each naming the
//! next: the table's metadata JSON ([`Table::parse`]), its current snapshot's manifest list
//! ([`manifests`]), and each manifest ([`TableFiles::read`]). Together they give the table's
//! columns, the files that hold its rows, and those that say which rows are deleted.
//!
//! What this crate does not know it refuses: a file or a delete it passed over would be a wrong
//! answer.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

use std::fmt;

pub mod append;
mod avro;
mod avro_write;
mod crc32;
mod field_ids;
mod inflate;
mod manifest;
mod partition;
mod room;
mod table;
mod vector;

pub use manifest::{
    manifests, Content, DataFile, DeleteFile, Deletes, Listed, Manifest, TableFiles,
};
pub use partition::{constant_bytes, range_bytes, Bounds, Constant, Constants, Ranges};
pub use room::{json_bytes, Room};
pub use table::{columns, Column, ColumnType, Table};
pub use vector::{bitmap_rows, vector_rows};

/// Why a table's metadata could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// It is not what the Iceberg or Avro specification allows, or it is cut short.
    Malformed(&'static str),
    /// It is valid, and uses what WCOL does not read.
    Unsupported(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(what) => write!(f, "malformed Iceberg metadata: {what}"),
            Self::Unsupported(what) => write!(f, "unsupported Iceberg table: {what}"),
        }
    }
}

impl std::error::Error for Error {}
