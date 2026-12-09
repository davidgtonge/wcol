//! Operator I/O, row and projection streams, and this crate's Wasm exports.

pub(crate) mod dict_traffic;
pub(crate) mod mem_growth;
pub mod operator;
pub mod operators;
pub mod runtime;

pub use crate::program::{
    dict_columns_from_ingest_groups, ingest_groups_from_plan, IngestGroup, IngestGroupChunk,
};
pub use runtime::{
    drive_operator, encode_data_batch_projection, encode_frame, partial_state_to_wcs_bytes,
    row_batches, AggregateOp, FilterOp, FinalizeOp, Operator, OperatorIo, OwnedWcolBatch,
    ParquetDecode, ReduceOp, StreamProgress, WcolStreamItem, FRAME_DATA_BATCH, FRAME_END,
    FRAME_PARTIAL,
};
