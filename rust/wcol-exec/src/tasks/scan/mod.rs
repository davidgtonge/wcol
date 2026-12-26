//! The scan task (`docs/scan-task.md`): its program, the scanner as its source, and
//! the task that runs them.

mod claims;
#[cfg(feature = "csv")]
pub mod csv;
pub mod input;
pub mod program;
pub mod scan_memory;
pub mod source;
#[cfg(test)]
pub mod split_combine;
pub mod task;
pub mod timings;

pub use scan_memory::ScanMemory;
