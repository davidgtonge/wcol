//! The `wcol` command (`wcol::command`).

// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

use std::process::ExitCode;

/// mimalloc, which `native_bench` measures; built with `alloc-track-native`, the counting
/// allocator that wraps it (`wcol_host::alloc_track`) is the global one instead.
#[cfg(not(feature = "alloc-track-native"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    wcol::command::run(std::env::args().skip(1)).into()
}
