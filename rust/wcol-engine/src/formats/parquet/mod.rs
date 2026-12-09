//! Parquet footers and output: the footer plan the planner reads, and the encoders that write
//! a task's rows. Scanner v2 decodes pages. No query logic.

pub mod schema;
pub mod stream_wcs;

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
    footer_span, leaf_byte_bounds, leaf_dictionary_bytes, leaf_distinct_upper, leaf_int_bounds,
    plan_footer, Chunk, Leaf, Plan,
};

#[derive(Debug)]
pub enum Error {
    Message(&'static str),
    Detail(String),
    BadFooter,
    Io(std::io::Error),
    Thrift(compact_parquet_thrift::Error),
    Page(compact_parquet_thrift::pages::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Message(message) => f.write_str(message),
            Error::Detail(message) => f.write_str(message),
            Error::BadFooter => f.write_str("invalid parquet footer"),
            Error::Io(err) => write!(f, "{err}"),
            Error::Thrift(err) => write!(f, "thrift {err:?}"),
            Error::Page(err) => write!(f, "page {err:?}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<compact_parquet_thrift::Error> for Error {
    fn from(err: compact_parquet_thrift::Error) -> Self {
        Error::Thrift(err)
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

impl From<crate::error::WcolError> for Error {
    fn from(err: crate::error::WcolError) -> Self {
        match err {
            crate::error::WcolError::Static(s) => Error::Message(s),
            // Any other kind keeps its full message (and so any mark the host matches on).
            other => Error::Detail(other.to_string()),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
use std::fs::File;
#[cfg(not(target_arch = "wasm32"))]
use std::io::{Read, Seek, SeekFrom};

#[cfg(not(target_arch = "wasm32"))]
pub fn read_footer(file: &mut File, file_size: u64) -> Result<Vec<u8>, Error> {
    if file_size < 12 {
        return Err(Error::BadFooter);
    }
    let mut tail = [0u8; 8];
    file.seek(SeekFrom::End(-8))?;
    file.read_exact(&mut tail)?;
    let (start, len) = footer_span(file_size, &tail)?;
    let len =
        usize::try_from(len).map_err(|_| Error::Message("footer larger than address space"))?;
    let mut footer = vec![0u8; len];
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(&mut footer)?;
    Ok(footer)
}

#[cfg(not(target_arch = "wasm32"))]
pub fn open_plan(path: &std::path::Path) -> Result<(File, Plan), Error> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let footer = read_footer(&mut file, size)?;
    let plan = plan_footer(&footer)?;
    Ok((file, plan))
}
