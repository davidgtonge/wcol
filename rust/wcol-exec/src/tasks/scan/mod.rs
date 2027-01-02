//! The scan task (`docs/scan-task.md`): its program, the scanner as its source, and
//! the task that runs them.

mod claims;
#[cfg(feature = "csv")]
pub mod csv;
#[cfg(feature = "native")]
pub mod held;
pub(crate) mod input;
pub mod program;
mod scan_memory;
pub(crate) mod source;
#[cfg(test)]
pub(crate) mod split_combine;
pub mod task;
pub mod timings;
#[cfg(feature = "vortex")]
pub mod vortex;

pub use scan_memory::ScanMemory;
