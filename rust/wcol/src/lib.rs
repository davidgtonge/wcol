//! Native entry points: `run_native`, which the bench and sizing binaries and the end-to-end
//! tests drive, and the allocator probe they measure with.

#![deny(unused, dead_code)]

pub mod alloc_track;
pub mod run_native;
