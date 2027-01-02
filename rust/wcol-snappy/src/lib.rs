#![doc = include_str!("../README.md")]
#![no_std]
#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod compress;
mod decompress;

pub use compress::{compress, max_compressed_len, CompressError};
pub use decompress::{decompress, decompressed_len, Decoder, DecompressError};
