//! Stream runtime: WCS framing, the operator driver, Wasm FFI.

pub use wcol_data::OwnedWcolBatch;
pub use wcol_data::SelectionMask;

pub mod ffi;

pub use wcol_data::wcs::{
    encode_data_batch_projection, encode_frame, FRAME_DATA_BATCH, FRAME_END, FRAME_PARTIAL,
};
