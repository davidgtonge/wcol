//! SQL over Iceberg tables whose files are in S3, or storage that speaks its protocol. A REST
//! catalog, or AWS Glue, says where a table's metadata is ([`catalog`]); the planner reads the metadata and
//! names the data files, which [`lake`] fetches for it; and the native host runs the query,
//! reading byte ranges of those files (`wcol-remote`).
//!
//! Between queries a [`Lake`](lake::Lake) keeps tables' metadata and footers in memory ([`kept`])
//! and blocks of their data files on local disk ([`blocks`], [`s3fifo`]).
//!
//! A [`Server`](server::Server) answers queries over HTTP: a bounded number at once ([`Turns`](wcol_remote::turns::Turns)),
//! each over its tables as the catalog last named them ([`versions`]), the heavy ones in the
//! background ([`background`]). What it does not answer it may hand to Athena ([`athena`]), whose own API
//! it then answers too.

pub mod athena;
pub mod aws;
mod background;
pub mod blocks;
pub mod catalog;
mod executions;
mod kept;
pub mod lake;
mod output;
mod prefetch;
mod result_set;
mod s3fifo;
pub mod server;
mod versions;
