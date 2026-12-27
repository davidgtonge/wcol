//! What is read of files elsewhere, kept between queries: [`Blocks`] of them on local disk, and in
//! memory what is small and read by every query ([`Kept`]).
//!
//! It knows neither where files are nor what is in them. Its user names a file ([`File`]), gives it a
//! way to fetch a range of bytes, and a [`Disk`] to keep blocks on. A name must stand for the same
//! bytes for ever, as nothing here goes stale: that of a file that may change says which version.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod blocks;
mod kept;
mod s3fifo;

pub use blocks::{blocks_of, runs, Blocks, Disk, File, Usage, BLOCK_BYTES};
pub use kept::Kept;
