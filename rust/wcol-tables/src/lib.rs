//! Tables that stay open between queries, and the queries over them. A table is of Parquet or CSV
//! files on this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's
//! ([`tables`]).
//!
//! An [`Engine`](engine::Engine) says what a table is now, and opens tables as they were when they
//! were last looked at for one query, which [`wcol::query::Query`] plans and runs. When a table is
//! looked at, and which queries run at once, is for the program that has it to say.
//!
//! A catalog's Iceberg tables are a [`Lake`](lake::Lake)'s, with the feature `iceberg`. All files
//! elsewhere are read by byte ranges (`wcol-remote`) through one cache of blocks on local disk
//! (`wcol-cache`, [`remote`]).

#![warn(clippy::unwrap_used)]

pub mod engine;
#[cfg_attr(not(feature = "iceberg"), path = "no_lake.rs")]
pub mod lake;
mod prefetch;
pub mod remote;
pub mod tables;

pub use prefetch::scanned;
