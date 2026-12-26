//! Execution: the stateful tasks a job's graph runs (scan, reduce, finalise, page copy, and
//! with the `kmeans` feature iterative), the kernels they call, the programs that configure them, the ports and spill
//! protocol between a task and its host, the session a host steps a task through, and the Wasm
//! exports. Each module uses only those below it: `ffi`, `stream_pool`, `tasks`, `transport`,
//! `kernels`, `program`.

#![deny(unused, dead_code)]
// Only `ffi` holds `unsafe`; tests also fill and read a session's slots as a host does.
#![cfg_attr(not(test), deny(unsafe_code))]
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

pub mod ffi;
pub mod kernels;
pub mod program;
pub mod stream_pool;
pub mod tasks;
pub mod transport;

#[cfg(test)]
mod testutil;
