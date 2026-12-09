//! Execution: the stateful tasks a job's graph runs (scan, reduce, finalise, page copy,
//! iterative), the kernels they call, the programs that configure them, the ports and spill
//! protocol between a task and its host, and the Wasm exports. Tasks call kernels; kernels
//! never call tasks.

#![deny(unused, dead_code)]

pub mod ffi;
pub mod kernels;
pub mod program;
pub mod tasks;
pub mod transport;

pub use wcol_aggregate::{CombineStats, ReduceStats};
#[cfg(test)]
mod testutil;
