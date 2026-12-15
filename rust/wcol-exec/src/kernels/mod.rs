//! Computations over borrowed inputs, writing to outputs their caller owns. A kernel knows
//! nothing of tasks, ports or the host.

pub mod compute;
pub mod filter;
pub mod kmeans;
pub mod project;
pub mod range;
pub mod sort;
pub mod topk;
