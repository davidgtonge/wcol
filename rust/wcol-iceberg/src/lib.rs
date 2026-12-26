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

pub mod append;
mod avro;
mod avro_write;
mod inflate;
mod manifest;
mod partition;
mod room;
mod table;
mod vector;

pub use manifest::{manifests, DataFile, DeleteFile, Deletes, Manifest, TableFiles};
pub use partition::{Bounds, Ranges};
pub use room::Room;
pub use table::{columns, Column, ColumnType, Table};
pub use vector::vector_rows;

/// Why a table's metadata could not be read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// It is not what the Iceberg or Avro specification allows, or it is cut short.
    #[error("malformed Iceberg metadata: {0}")]
    Malformed(&'static str),
    /// It is valid, and uses what WCOL does not read.
    #[error("unsupported Iceberg table: {0}")]
    Unsupported(String),
}
