//! Node Wasm. The statics below keep `wcol-exec`'s exports linked: allocation, errors and
//! telemetry, the stream pool, and with `kmeans` its resident k-means.

#![deny(unused, dead_code)]
#![forbid(unsafe_code)]
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

/// dlmalloc grows a block in place on `realloc`, so a growing buffer never holds two copies
/// at once (about 96 KB of Wasm, which the size budget allows for).
#[cfg(target_arch = "wasm32")]
#[global_allocator]
static ALLOCATOR: dlmalloc::GlobalDlmalloc = dlmalloc::GlobalDlmalloc;

#[used]
static KEEP_NODE_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::memory::NODE_EXPORTED_FFI_LEN] = wcol_exec::ffi::memory::NODE_EXPORTED_FFI;

#[used]
static KEEP_STREAM_POOL_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::pool::STREAM_POOL_FFI_LEN] = wcol_exec::ffi::pool::STREAM_POOL_FFI;

#[cfg(feature = "kmeans")]
#[used]
static KEEP_RESIDENT_FFI: [wcol_exec::ffi::memory::FfiSymbol; 4] =
    wcol_exec::ffi::pool::resident::RESIDENT_FFI;
