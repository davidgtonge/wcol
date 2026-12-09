//! Node Wasm. The relocations below keep the engine's allocation, error and telemetry FFI.

#![deny(unused, dead_code)]

#[allow(dead_code)]
#[used]
static KEEP_NODE_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::memory::NODE_EXPORTED_FFI_LEN] = wcol_exec::ffi::memory::NODE_EXPORTED_FFI;

#[allow(dead_code)]
#[used]
static KEEP_STREAM_POOL_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::pool::STREAM_POOL_FFI_LEN] = wcol_exec::ffi::pool::STREAM_POOL_FFI;
