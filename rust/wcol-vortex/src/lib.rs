//! Vortex files (<https://docs.vortex.dev>) read without the Vortex library, as WCOL batches.
//!
//! The edition read is `core2026.08.1`. A file does not name its edition, so each layout, array
//! and type is gone by its ID, and one that is not read is refused by that ID. The design is in
//! `docs/diary/decisions/vortex-scanner.md`.
//!
//! Text is lent as it is stored, as `wcol-parquet` lends it: neither checks that it is UTF-8,
//! and what needs it to be does.
//!
//! No I/O is done here: [`open`] says where the footer lies, and a [`Scanner`] asks for reads.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod encoding;
mod flat;
mod footer;
mod layout;
mod proto;
mod scanner;
mod segment;
mod types;
mod zones;

pub use footer::{open, File, Footer, Listed, Opening};
pub use layout::{Chunk, Column, Dictionary, Span};
pub use scanner::{Action, Batch, Config, Counters, Event, Filter, Scanner};
pub use types::{PType, Type};
pub use zones::Zones;

use wcol_data::error::{ErrorClass, WcolError};

/// The file does not hold what its format says it must.
fn damaged(what: &'static str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, format!("damaged Vortex file: {what}"))
}

/// The file may be well formed, and holds what is not read.
fn refused(what: impl std::fmt::Display) -> WcolError {
    WcolError::new(ErrorClass::Refused, format!("Vortex: {what} is not read"))
}
