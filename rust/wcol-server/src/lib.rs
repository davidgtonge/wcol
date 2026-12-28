//! A query server: SQL over HTTP, answered on the native host. A table is of Parquet or CSV files on
//! this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's ([`tables`]).
//!
//! A [`Server`](server::Server) answers a bounded number of queries at once
//! ([`Turns`](wcol_remote::turns::Turns)), each over its tables as they were last looked at
//! ([`versions`]), the heavy ones in the background ([`background`]). An [`Engine`](engine::Engine)
//! plans and runs each, until it is to stop. What bounds a request is `wcol-request`'s.
//!
//! Of a catalog's Iceberg tables, a [`Lake`](wcol_lake::Lake) says which files they are of. Their
//! footers are kept in memory between queries ([`footers`]). All files elsewhere are
//! read by byte ranges (`wcol-remote`) through one cache of blocks on local disk (`wcol-cache`,
//! [`remote`]).
//!
//! It can stand in front of Amazon Athena, which then answers what it does not (`wcol-athena`).

#![warn(clippy::unwrap_used)]

mod background;
pub mod callers;
pub mod engine;
pub mod footers;
mod heavy_texts;
pub mod open_files;
mod prefetch;
pub mod remote;
mod rest;
pub mod server;
pub mod tables;
mod versions;
