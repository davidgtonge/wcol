//! Parquet footers and output: the footer plan the planner reads, and the encoders that write
//! a task's rows. Scanner v2 decodes pages. No query logic.

pub mod schema;

pub mod alloc_track;
mod encode;
mod partitioned;

pub use encode::{
    export_sink_columns, sink_columns, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn,
};
pub use partitioned::{
    partition_path_value, PartitionValue, PartitionedParquetEncode, FRAME_CLOSE, FRAME_DATA,
    FRAME_OPEN, MAX_FILES, MAX_OPEN_FILES,
};
pub use schema::{
    leaf_byte_bounds, leaf_dictionary_bytes, leaf_distinct_upper, leaf_int_bounds, plan_footer,
    Chunk, Leaf, Plan,
};

#[derive(Debug)]
pub enum Error {
    Message(&'static str),
    Detail(String),
    Footer(wcol_scanner_v2::footer::FooterError),
    Io(std::io::Error),
    Thrift(compact_parquet_thrift::Error),
    Page(compact_parquet_thrift::pages::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Message(message) => f.write_str(message),
            Error::Detail(message) => f.write_str(message),
            Error::Footer(err) => write!(f, "parquet footer {err:?}"),
            Error::Io(err) => write!(f, "{err}"),
            Error::Thrift(err) => write!(f, "thrift {err:?}"),
            Error::Page(err) => write!(f, "page {err:?}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for wcol_data::error::WcolError {
    fn from(value: Error) -> Self {
        Self::Dynamic(value.to_string())
    }
}

impl From<compact_parquet_thrift::Error> for Error {
    fn from(err: compact_parquet_thrift::Error) -> Self {
        Error::Thrift(err)
    }
}

impl From<wcol_scanner_v2::footer::FooterError> for Error {
    fn from(err: wcol_scanner_v2::footer::FooterError) -> Self {
        Error::Footer(err)
    }
}

impl From<compact_parquet_thrift::pages::Error> for Error {
    fn from(err: compact_parquet_thrift::pages::Error) -> Self {
        Error::Page(err)
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::Io(err)
    }
}

impl From<wcol_data::error::WcolError> for Error {
    fn from(err: wcol_data::error::WcolError) -> Self {
        match err {
            wcol_data::error::WcolError::Static(s) => Error::Message(s),
            // Any other kind keeps its full message (and so any mark the host matches on).
            other => Error::Detail(other.to_string()),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
use std::fs::File;
#[cfg(not(target_arch = "wasm32"))]
use std::io::{Read, Seek, SeekFrom};

/// A file's footer plan, and the file.
#[cfg(not(target_arch = "wasm32"))]
pub fn open_plan(path: &std::path::Path) -> Result<(File, Plan), Error> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut tail = [0u8; 8];
    file.seek(SeekFrom::End(-8))?;
    file.read_exact(&mut tail)?;
    let range = wcol_scanner_v2::footer::metadata_range(size, &tail)?;
    let len = usize::try_from(range.end - range.start)
        .map_err(|_| Error::Message("footer larger than address space"))?;
    let mut metadata = vec![0u8; len];
    file.seek(SeekFrom::Start(range.start))?;
    file.read_exact(&mut metadata)?;
    let plan = plan_footer(&metadata, size)?;
    Ok((file, plan))
}
