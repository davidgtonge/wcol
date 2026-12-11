//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive; `run_procs`, which runs a graph across processes on the same runner; a JSON
//! job on the native host (`native_job`), which the bench and the `native_run` command run;
//! and the allocator probe and the OS's count of the process's use they measure with.

#![deny(unused, dead_code)]

pub mod alloc_track;
pub mod native_job;
pub mod run_native;
pub mod run_procs;
pub mod usage;
