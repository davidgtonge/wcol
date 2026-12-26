//! A query server: SQL over HTTP, answered on the native host. A table is of Parquet or CSV files on
//! this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's ([`tables`]).
//!
//! A [`Server`](server::Server) answers a bounded number of queries at once
//! ([`Turns`](wcol_remote::turns::Turns)), each over its tables as they were last looked at
//! ([`versions`]), the heavy ones in the background ([`background`]). An [`Engine`](engine::Engine)
//! plans and runs each.
//!
//! A [`Lake`](lake::Lake), where there is one, reads the Iceberg tables: a REST catalog, or AWS
//! Glue, says where a table's metadata is ([`catalog`]); the planner reads the metadata and names
//! the data files. Between queries it keeps metadata and footers in memory. All files elsewhere are
//! read by byte ranges (`wcol-remote`) through one cache of blocks on local disk (`wcol-cache`,
//! [`remote`]).
//!
//! It can stand in front of Amazon Athena, which then answers what it does not ([`athena`]).

pub mod athena;
pub mod aws;
mod background;
pub mod catalog;
pub mod engine;
pub mod lake;
mod prefetch;
pub mod remote;
pub mod server;
pub mod tables;
mod versions;
