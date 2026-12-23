//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; a JSON job on the native host (`native_job`), which the bench and the
//! `native_run` command run; and the allocator probe and the OS's count of the process's use they
//! measure with.
//!
//! Windows has what `native_run` needs. The rest is Unix only: the footer cache's file identity
//! and the count of the process's use.

#![deny(unused, dead_code)]

pub mod alloc_track;
#[cfg(feature = "arrow")]
pub mod arrow;
#[cfg(feature = "arrow")]
pub mod arrow_table;
mod file_at;
#[cfg(unix)]
pub mod footer_cache;
pub mod native_job;
pub mod run_native;
#[cfg(feature = "arrow")]
pub mod session;
#[cfg(unix)]
pub mod usage;
