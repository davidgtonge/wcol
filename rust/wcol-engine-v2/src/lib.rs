//! The v2 host (`wcol-reducer-v2/docs/v2-host.md`): the stream pool, which every task of a job
//! runs in, and the v2 tasks it hosts. Until cut-over the pool also runs the old host's
//! `GraphHost` as one of its drivers.
//!
//! It reaches into `wcol-engine` only through `wcol_engine::for_v2`.

#![deny(unused, dead_code)]

pub mod ffi;
pub mod finalise;
mod page_copy;
pub mod port_budget;
pub mod reducer_v2;
mod row_sink;
pub mod scan_task;
pub mod stream_pool;

pub use wcol_reducer_v2::{CombineStats, ReduceStats};
#[cfg(test)]
mod testutil;
