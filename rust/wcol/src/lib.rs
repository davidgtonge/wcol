//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; `run_procs`, which runs a graph across processes on the same runner; a JSON
//! job on the native host (`native_job`), which the bench and the `native_run` command run;
//! and the allocator probe and the OS's count of the process's use they measure with.
//!
//! Windows has what `native_run` needs. The rest is Unix only: processes that share a run's
//! edges, the footer cache's file identity, and the count of the process's use.

#![deny(unused, dead_code)]
// `run_native`'s parts for `run_procs`, which Windows leaves out.
#![cfg_attr(windows, allow(dead_code))]

pub mod alloc_track;
mod file_at;
#[cfg(unix)]
pub mod footer_cache;
pub mod native_job;
pub mod run_native;
#[cfg(unix)]
pub mod run_procs;
#[cfg(unix)]
pub mod usage;
