//! What people run of WCOL natively, each on the native host (`wcol-host`): a query over files on
//! disk ([`query`]), its answer a batch at a time ([`answer`]), through Arrow's C interface
//! ([`arrow_c`]), of which the `wcol-arrow` crate makes record batches, or as Parquet files
//! ([`export`]); and files in S3 and at URLs (`remote`, a feature).
//!
//! The docs leave out what only WCOL's own crates use, which may change in any release: the `wcol`
//! command (`command`), what its packages for other languages share (`package`), and jobs as the
//! planner has them (`native_job`), which the bench and the server run.
//!
//! Windows has what `wcol` needs.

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
pub use wcol_host::run_native::{Executor, Order, Threads};
pub use wcol_plan::plan::ResultType;
/// For WCOL's own crates: what planning reads of a file ([`query::Tables::files`]).
#[doc(hidden)]
pub use wcol_plan::plan::TableFile;

/// Its README's example, compiled as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
