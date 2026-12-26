//! What people run of WCOL natively, each on the native host (`wcol-host`): a job whose answer
//! is JSON (`native_job`), which the bench runs, or Parquet files (`export`); a query over files
//! on disk (`query`), which the Node.js package runs, as does the `wcol` command (`command`),
//! its answer a batch at a time (`answer`), or through Arrow's C interface (`arrow_c`), of which
//! the `wcol-arrow` crate makes the record batches that the Python package gives; the command's
//! files in S3 and at URLs (`remote`, a feature), and what the packages share (`package`).
//!
//! Windows has what `wcol` needs.

// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]
#![deny(unused, dead_code)]
// `unsafe` is for the OS, the CPU's account of itself and Arrow's C interface, each use allowed
// where it is; tests may use it.
#![cfg_attr(not(test), deny(unsafe_code))]

pub mod answer;
pub mod arrow_c;
#[cfg(feature = "native")]
pub mod command;
pub mod export;
mod file_version;
pub mod native_job;
pub mod package;
pub mod query;
#[cfg(feature = "remote")]
pub mod remote;

// Other crates' types that this crate's own functions take and give, so that their caller can name
// them. Everything else of the host's is `wcol_host`'s to name.
pub use wcol_data::error::{ErrorClass, WcolError, WcolResult};
pub use wcol_host::run_native::{Executor, NativeRun, Order, Source, Threads};
