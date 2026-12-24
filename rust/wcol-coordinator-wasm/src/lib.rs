//! Coordinator Wasm. Planning (`wcol_plan_job`), streaming reduce, the coordinator's
//! fragments, client JSON, and with `kmeans` the k-means rounds.

#![deny(unused, dead_code)]
#![forbid(unsafe_code)]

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

#[cfg(feature = "kmeans")]
#[allow(dead_code)]
#[used]
static KEEP_KMEANS_FFI: (
    [wcol_exec::ffi::memory::FfiSymbol; 4],
    [wcol_exec::ffi::memory::FfiSymbol; 6],
) = (
    wcol_exec::ffi::pool::resident::RESIDENT_FFI,
    wcol_exec::ffi::kmeans::ITERATIVE_COORDINATOR_FFI,
);

#[allow(dead_code)]
#[used]
static KEEP_JSON_FFI: [wcol_exec::ffi::memory::FfiSymbol; 2] = wcol_exec::ffi::json::JSON_FFI;
#[allow(dead_code)]
#[used]
static KEEP_PLAN_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_plan::plan::host_ffi::EXPORTED_FFI_LEN] = wcol_plan::plan::host_ffi::EXPORTED_FFI;
