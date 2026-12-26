//! What people run of WCOL natively, each on the native host (`wcol-host`): a job whose answer
//! is JSON (`native_job`), which the bench runs, or Parquet files (`export`); a query over files
//! on disk (`query`), which the Node.js package runs, as does the `wcol` command (`command`),
//! its answer as Arrow record batches (`arrow`, a feature), which the Python package gives, the
//! command's files in S3 and at URLs (`remote`, a feature), and what the packages share
//! (`package`).
//!
//! Windows has what `wcol` needs.

#![deny(unused, dead_code)]
// `unsafe` is for the OS, the CPU's account of itself and Arrow, each use allowed where it is;
// tests may use it.
#![cfg_attr(not(test), deny(unsafe_code))]

#[cfg(feature = "arrow")]
pub mod arrow;
#[cfg(feature = "native")]
pub mod command;
pub mod export;
mod file_version;
pub mod native_job;
#[cfg(feature = "native")]
pub mod package;
pub mod query;
#[cfg(feature = "remote")]
mod remote;

// The host's runtime is `wcol-host`'s. These are the paths it had when it was here, kept for
// programs outside this repository; code here names `wcol_host`.
#[cfg(unix)]
pub use wcol_host::usage;
pub use wcol_host::{alloc_track, run_native, usable_memory};
