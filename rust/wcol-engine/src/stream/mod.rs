//! Canonical WCOL batches, dictionaries, partial state, and WCS1 wire framing.

pub mod batch;
pub mod core;
pub mod projection;
pub mod wcs;

pub use wcs::{
    encode_data_batch_projection, encode_frame, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END,
    FRAME_PARTIAL,
};

pub use batch::{
    utf8_span, DictEntries, DictionaryValues, OwnedWcolBatch, SelectionMask, WcolBatch, WcolColumn,
};
