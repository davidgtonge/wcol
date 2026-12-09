//! Node Wasm. The relocations below keep the engine's allocation, error and telemetry FFI.

#![deny(unused, dead_code)]

#[allow(dead_code)]
#[used]
static KEEP_NODE_FFI: [wcol_engine::exec::runtime::ffi::FfiSymbol;
    wcol_engine::exec::runtime::ffi::NODE_EXPORTED_FFI_LEN] =
    wcol_engine::exec::runtime::ffi::NODE_EXPORTED_FFI;

#[allow(dead_code)]
#[used]
static KEEP_STREAM_POOL_FFI: [wcol_engine::for_v2::ffi::FfiSymbol;
    wcol_engine_v2::ffi::STREAM_POOL_FFI_LEN] = wcol_engine_v2::ffi::STREAM_POOL_FFI;
