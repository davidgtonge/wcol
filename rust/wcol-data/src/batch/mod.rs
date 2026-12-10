//! Canonical in-memory WCOL batches (owned + borrowed views).

mod owned_batch;
mod wcol_batch;

pub use owned_batch::{I64Column, OwnedWcolBatch};
pub use wcol_batch::{
    pack_utf8, utf8_span, DictEntries, DictRef, DictionaryId, DictionaryValues, Entries, Entry,
    EntryKind, WcolBatch, WcolColumn,
};
