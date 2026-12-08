//! The v2 host's scan task (`docs/scan-task.md`): its program, scanner v2 as its source, and
//! the task that runs them.

pub mod combine;
pub mod copy_stats;
pub mod program;
pub mod scan_memory;
pub mod source;
#[cfg(test)]
pub mod split_combine;
pub mod task;
pub mod timings;

pub use combine::{take_keyless_offset_sums, KeyingStats};
pub use copy_stats::CopyStats;
pub use scan_memory::ScanMemory;
pub use wcol_scanner_v2::Counters;
