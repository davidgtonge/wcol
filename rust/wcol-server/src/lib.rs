//! A query server: SQL over HTTP, answered on the native host. A table is of Parquet or CSV files on
//! this machine, of Parquet files in S3 or at URLs, or an Iceberg one of a catalog's
//! ([`tables`](wcol_tables::tables)).
//!
//! A [`Server`](server::Server) answers a bounded number of queries at once
//! ([`Turns`](wcol_remote::turns::Turns)), each over its tables as they were last looked at
//! ([`versions`]), the heavy ones in the background ([`background`]). `wcol-tables` keeps the tables
//! open between queries, and its [`Engine`](wcol_tables::engine::Engine) plans and runs each, until
//! it is to stop. What bounds a request is `wcol-request`'s.
//!
//! It can stand in front of Amazon Athena, which then answers what it does not (`wcol-athena`).

#![warn(clippy::unwrap_used)]

mod background;
pub mod callers;
mod heavy_texts;
pub mod open_files;
mod rest;
pub mod server;
pub mod trino;
mod versions;
