//! The native host: every task of one planned graph, run in this process (`run_native`), with
//! the files it reads and writes in place (`file_at`), the memory the process may use
//! (`usable_memory`), and what a run is measured with: the allocator probe (`alloc_track`) and
//! the OS's count of the process's use (`usage`, Unix only).

// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]
#![deny(unused, dead_code)]
// `unsafe` is for the OS and the allocator, each use expected where it is; tests may use it.
#![cfg_attr(not(test), deny(unsafe_code))]

pub mod alloc_track;
pub mod file_at;
pub mod run_native;
pub mod usable_memory;
#[cfg(unix)]
pub mod usage;
