//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; a job on the native host, whose answer is JSON (`native_job`), which the bench
//! runs, or Parquet files (`export`); a query over files on disk (`query`), which the Node.js
//! package runs, as does the `wcol` command (`command`), its answer a batch at a time (`answer`),
//! or through Arrow's C interface (`arrow_c`), of which the `wcol-arrow` crate makes the record
//! batches that the Python package gives, the command's files in S3 and at URLs
//! (`remote`, a feature), what the packages share (`package`), and the memory a process may use
//! (`usable_memory`); and the allocator probe and the OS's count of
//! the process's use they measure with.
//!
//! Windows has what `wcol` needs. The count of the process's use is Unix only.

#![deny(unused, dead_code)]
// `unsafe` is for the OS, the allocator and Arrow's C interface, each use allowed where it is; tests may use it.
#![cfg_attr(not(test), deny(unsafe_code))]

pub mod alloc_track;
pub mod answer;
pub mod arrow_c;
#[cfg(feature = "native")]
pub mod command;
pub mod export;
mod file_at;
mod file_version;
pub mod native_job;
pub mod package;
pub mod query;
#[cfg(feature = "remote")]
mod remote;
pub mod run_native;
pub mod usable_memory;
#[cfg(unix)]
pub mod usage;
