//! A query server: SQL over HTTP, answered on the native host. A table is of Parquet or CSV files on
//! this machine, or an Iceberg one of a catalog's, whose files are in S3 or storage that speaks its
//! protocol ([`tables`]).
//!
//! A [`Server`](server::Server) answers a bounded number of queries at once
//! ([`Turns`](wcol_remote::turns::Turns)), each over its tables as they were last looked at
//! ([`versions`]), the heavy ones in the background ([`background`]). An [`Engine`](engine::Engine)
//! plans and runs each, until it is to [`stop`].
//!
//! A [`Lake`](lake::Lake), where there is one, reads the Iceberg tables: a REST catalog, or AWS
//! Glue, says where a table's metadata is ([`catalog`]); the planner reads the metadata and names
//! the data files, whose byte ranges are fetched for it (`wcol-remote`). Between queries it keeps
//! metadata and footers in memory ([`kept`]) and blocks of data files on local disk ([`blocks`],
//! [`s3fifo`]).
//!
//! It can stand in front of Amazon Athena, which then answers what it does not ([`athena`]).

#![warn(clippy::unwrap_used)]

pub mod athena;
pub mod aws;
mod background;
pub mod blocks;
pub mod callers;
pub mod catalog;
pub mod engine;
mod kept;
pub mod lake;
mod prefetch;
pub mod room;
mod s3fifo;
pub mod server;
pub mod stop;
pub mod tables;
mod versions;
