#![doc = include_str!("../README.md")]
//!
//! # Where things are
//!
//! - [`query`] opens tables and runs queries over them.
//! - [`answer`] gives an answer's rows a batch at a time.
//! - [`arrow_c`] gives them through Arrow's C interface, and takes tables through it.
//! - [`export`] writes them as Parquet files.
//! - `remote`, with the feature of that name, reads files in S3 and at URLs.
//!
//! A public item that these docs leave out is for WCOL's own crates, and may change in any release.

// Hidden are the `wcol` command (`command`), what the packages for other languages share
// (`package`), and jobs as the planner has them (`native_job`), which the bench and the server run.

#![warn(clippy::unwrap_used)]
#![deny(unused, dead_code)]
// `unsafe` is for the OS, the CPU's account of itself and Arrow's C interface, each use allowed
// where it is; tests may use it.
#![cfg_attr(not(test), deny(unsafe_code))]

pub mod answer;
pub mod arrow_c;
#[cfg(feature = "native")]
#[doc(hidden)]
pub mod command;
#[cfg_attr(not(feature = "delta"), path = "no_delta.rs")]
mod delta;
pub mod export;
mod file_version;
mod footer;
#[doc(hidden)]
pub mod native_job;
mod open_file;
#[doc(hidden)]
pub mod package;
pub mod query;
#[cfg(feature = "remote")]
pub mod remote;

// Other crates' types that this crate's own functions take and give, so that their caller can name
// them, and make or read their values. Everything else is for its own crate to name.
pub use wcol_data::catalog::{Logical, TimeUnit};
pub use wcol_data::error::{ErrorClass, WcolError, WcolResult};
pub use wcol_data::{FloatVec, IntVec, OwnedColumn, OwnedData};
pub use wcol_host::run_native::Threads;
/// For WCOL's own crates: what a job runs on ([`native_job`]).
#[doc(hidden)]
pub use wcol_host::run_native::{Executor, Order};
pub use wcol_plan::plan::ResultType;
/// For WCOL's own crates: what planning reads of a file ([`query::Tables::files`]).
#[doc(hidden)]
pub use wcol_plan::plan::TableFile;
