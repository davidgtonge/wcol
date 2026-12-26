//! Canonical WCOL data: batches and their column views, dictionaries, the selection mask's
//! layout, the column catalog, and the wire they travel on (WCS1 frames, row-frame and
//! dictionary-frame payloads, row egress and ingress).

#![deny(unused, dead_code)]
#![forbid(unsafe_code)]
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

pub mod batch;
pub mod catalog;
pub mod date;
pub mod dictionary_frame;
pub mod error;
pub mod float_key;
pub mod mask;
mod projection;
pub mod wcs;
pub mod wcs_frame;
mod wcs_projection;
mod wcs_row_stream;

pub use wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, FRAME_PARTIAL};

pub use batch::{
    emptied_views, holds_null, text_end, utf8_span, DictEntries, DictRef, DictionaryId,
    DictionaryValues, Entries, Entry, EntryKind, FloatValues, FloatVec, IntValues, IntVec,
    OwnedColumn, OwnedData, OwnedWcolBatch, WcolBatch, WcolColumn,
};
pub use mask::SelectionMask;
pub use wcs_row_stream::{
    RowBatchWcsEgress, RowBatchWcsIngress, RowFrameForward, DECODED_PER_FRAME_BYTE,
};
