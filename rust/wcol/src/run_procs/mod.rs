//! The multiprocess native host: one graph run by several processes, each with its own
//! workers, on `run_native`'s scheduler, task contract and edges.
//!
//! - **The coordinator places, the processes run.** [`placement`] puts each task on a process
//!   and splits the budget, a pure function of the plan and the process count, before any
//!   process starts.

mod place;

pub use place::{placement, Placement};
