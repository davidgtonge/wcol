//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; a job on the native host, whose answer is JSON (`native_job`), which the bench
//! runs, or Parquet files (`export`); a query over files on disk (`query`), which the Node.js
//! package runs, as does the `wcol` command (`command`), its answer as Arrow record batches
//! (`arrow`, a feature), which the Python package gives, the command's files in S3 and at URLs
//! (`remote`, a feature), what the packages share (`package`), and the memory a process may use
//! (`usable_memory`); and the allocator probe and the OS's count of
//! the process's use they measure with.
//!
//! Windows has what `wcol` needs. The count of the process's use is Unix only.

#![deny(unused, dead_code)]
// `unsafe` is for the OS and the allocator, each use allowed where it is; tests may use it.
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

// The host's runtime (`wcol-host`), by the paths it had when it was here.
use wcol_host::file_at;
#[cfg(unix)]
pub use wcol_host::usage;
pub use wcol_host::{alloc_track, run_native, usable_memory};
