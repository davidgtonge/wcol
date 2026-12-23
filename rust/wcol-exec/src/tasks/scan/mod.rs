//! The scan task (`docs/scan-task.md`): its program, the scanner as its source, and
//! the task that runs them.

pub mod combine;
pub mod input;
#[cfg(feature = "native")]
pub mod memory;
pub mod program;
pub mod scan_memory;
pub mod source;
#[cfg(test)]
pub mod split_combine;
pub mod task;
pub mod timings;

pub use combine::KeyingStats;
pub use scan_memory::ScanMemory;
