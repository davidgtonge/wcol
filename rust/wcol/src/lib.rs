//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; a job on the native host, whose answer is JSON (`native_job`), which the bench
//! runs, or Parquet files (`export`); a query over files on disk (`query`), which the Node.js
//! package runs, as does the `wcol` command (`command`), its answer as Arrow record batches
//! (`arrow`, a feature), which the Python package gives, what the packages share (`package`), and
//! the memory a process may use (`usable_memory`); and the allocator probe and the OS's count of
//! the process's use they measure with.
//!
//! Windows has what `wcol` needs. The rest is Unix only: the footer cache, which tells files by
//! their inodes, and the count of the process's use.

#![deny(unused, dead_code)]

pub mod alloc_track;
#[cfg(feature = "arrow")]
pub mod arrow;
#[cfg(feature = "native")]
pub mod command;
pub mod export;
mod file_at;
mod file_version;
#[cfg(unix)]
pub mod footer_cache;
pub mod native_job;
#[cfg(feature = "native")]
pub mod package;
pub mod query;
pub mod run_native;
pub mod usable_memory;
#[cfg(unix)]
pub mod usage;
