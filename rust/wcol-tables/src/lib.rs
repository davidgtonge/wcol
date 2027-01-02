//! Tables that stay open between queries, and the queries over them. A table is of Parquet or CSV
//! files on this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's
//! ([`tables`]).
//!
//! An [`Engine`](engine::Engine) says what a table is now, and opens tables as they were when they
//! were last looked at for one query, which [`wcol::query::Query`] plans and runs. When a table is
//! looked at, and which queries run at once, is for the program that has it to say.
//!
//! Of a catalog's Iceberg tables, a [`Lake`](wcol_lake::Lake) says which files they are of. Their
//! footers are kept in memory between queries ([`footers`]). All files elsewhere are
//! read by byte ranges (`wcol-remote`) through one cache of blocks on local disk (`wcol-cache`,
//! [`remote`]).

#![warn(clippy::unwrap_used)]

pub mod engine;
pub mod footers;
mod prefetch;
pub mod remote;
pub mod tables;

pub use prefetch::scanned;
