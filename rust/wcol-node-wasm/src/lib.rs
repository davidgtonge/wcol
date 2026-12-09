//! Node Wasm. The relocations below keep the engine's allocation, error and telemetry FFI.

#![deny(unused, dead_code)]

/// dlmalloc grows a block in place on `realloc`, so a growing buffer never holds two copies
/// at once (about 96 KB of Wasm, which the size budget allows for).
#[cfg(target_arch = "wasm32")]
#[global_allocator]
static ALLOCATOR: dlmalloc::GlobalDlmalloc = dlmalloc::GlobalDlmalloc;

#[allow(dead_code)]
#[used]
static KEEP_NODE_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::memory::NODE_EXPORTED_FFI_LEN] = wcol_exec::ffi::memory::NODE_EXPORTED_FFI;

#[allow(dead_code)]
#[used]
static KEEP_STREAM_POOL_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::pool::STREAM_POOL_FFI_LEN] = wcol_exec::ffi::pool::STREAM_POOL_FFI;
