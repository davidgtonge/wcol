//! Operator I/O, row and projection streams, and this crate's Wasm exports.

pub mod operators;
pub mod runtime;

pub use runtime::{
    encode_data_batch_projection, encode_frame, OwnedWcolBatch, FRAME_DATA_BATCH, FRAME_END,
    FRAME_PARTIAL,
};
