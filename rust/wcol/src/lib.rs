//! What people run of WCOL natively, each on the native host (`wcol-host`): a job whose answer
//! is JSON (`native_job`), which the bench runs, or Parquet files (`export`); a query over files
//! on disk (`query`), which the Node.js package runs, as does the `wcol` command (`command`),
//! its answer a batch at a time (`answer`), or through Arrow's C interface (`arrow_c`), of which
//! the `wcol-arrow` crate makes the record batches that the Python package gives; the command's
//! files in S3 and at URLs (`remote`, a feature), and what the packages share (`package`).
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
pub mod command;
pub mod export;
mod file_version;
mod footer;
pub mod native_job;
mod open_file;
pub mod package;
pub mod query;
#[cfg(feature = "remote")]
pub mod remote;

// Other crates' types that this crate's own functions take and give, so that their caller can name
// them, and make or read their values. Everything else is for its own crate to name.
pub use wcol_data::catalog::{Logical, TimeUnit};
pub use wcol_data::error::{ErrorClass, WcolError, WcolResult};
pub use wcol_data::{FloatVec, IntVec, OwnedColumn, OwnedData};
pub use wcol_host::run_native::{Executor, NativeRun, Order, SinkOutput, Source, Threads};
pub use wcol_parquet::Plan as ParquetPlan;
pub use wcol_plan::plan::job::{Job, PlannerHints};
pub use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};
pub use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile, TaskProgram};

/// Its README's example, compiled as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
