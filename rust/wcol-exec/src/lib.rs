//! Execution: the stateful tasks a job's graph runs (scan, reduce, finalise, page copy, and
//! with the `kmeans` feature iterative), the kernels they call, the programs that configure them, the ports and spill
//! protocol between a task and its host, and the Wasm exports. Tasks call kernels; kernels
//! never call tasks.

#![deny(unused, dead_code)]
// Only `ffi` holds `unsafe`; tests also fill and read a session's slots as a host does.
#![cfg_attr(not(test), deny(unsafe_code))]

pub mod ffi;
pub mod kernels;
pub mod program;
pub mod tasks;
pub mod transport;

#[cfg(test)]
mod testutil;
