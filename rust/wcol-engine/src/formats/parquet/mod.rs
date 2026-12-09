//! The Parquet export split by output values (`partitionBy`), and the native allocator probe.
//! The plain encoder and the footer plan are `wcol-parquet`'s.

pub mod alloc_track;
mod partitioned;

pub use partitioned::{
    partition_path_value, PartitionValue, PartitionedParquetEncode, FRAME_CLOSE, FRAME_DATA,
    FRAME_OPEN, MAX_FILES, MAX_OPEN_FILES,
};
