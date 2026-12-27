//! `WCOLpjv1` columnar projection blobs (WCOL wire / batch columns): one body format, whatever
//! the kinds of its columns.

mod read;
mod write;

pub use read::decode_projection;
pub use write::{max_rows_for_body_budget, projection_body_byte_len, write_projection, FrameSizes};

pub const PROJ_MAGIC: &[u8; 8] = b"WCOLpjv1";
pub const PROJ_KIND_DICT_ID: u8 = 1;
pub const PROJ_KIND_I64: u8 = 3;
pub const PROJ_KIND_F64: u8 = 4;
pub const PROJ_KIND_UTF8: u8 = 5;

/// LSB-first validity bitmap (`row & 7` bit index).
pub const PROJ_NULL_BITMAP: u8 = 1;
/// All rows valid; no null bytes in section.
pub const PROJ_NULL_ALL_VALID: u8 = 2;

#[cfg(test)]
mod tests;
