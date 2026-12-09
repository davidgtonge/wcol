//! Operator I/O, row and projection streams, and this crate's Wasm exports.

pub(crate) mod dict_traffic;
pub(crate) mod mem_growth;
pub mod operator;
pub mod operators;
pub mod runtime;

pub use runtime::{
    drive_operator, encode_data_batch_projection, encode_frame, row_batches, FilterOp, Operator,
    OperatorIo, OwnedWcolBatch, StreamProgress, WcolStreamItem, FRAME_DATA_BATCH, FRAME_END,
    FRAME_PARTIAL,
};
