//! Stream runtime: WCS framing, the operator driver, Wasm FFI.

pub use crate::ops::query::SelectionMask;
pub use crate::stream::OwnedWcolBatch;

pub mod ffi;

pub use crate::stream::wcs::{
    encode_data_batch_projection, encode_frame, FRAME_DATA_BATCH, FRAME_END, FRAME_PARTIAL,
};
