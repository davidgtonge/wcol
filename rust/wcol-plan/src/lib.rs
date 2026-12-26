//! Coordinator planner: SQL parsing, logical and physical planning, and the job graph. It
//! emits the programs `wcol-exec` runs; `wcol-exec` does not depend on it.

#![deny(unused, dead_code)]
// Only `plan::host_ffi` holds `unsafe`.
#![deny(unsafe_code)]
#![warn(clippy::unwrap_used)]

pub mod plan;
