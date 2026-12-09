//! WCOL unified streaming engine.

#![deny(unused, dead_code)]

pub mod alloc_track;
pub mod run_native;

/// Keep engine and planner C exports in the cdylib. Copying the pointer tables
/// emits relocations so `--gc-sections` does not drop `no_mangle` symbols that
/// live in the rlib dependencies.
#[allow(dead_code)]
#[used]
static KEEP_ENGINE_FFI: [wcol_exec::ffi::memory::FfiSymbol;
    wcol_exec::ffi::memory::NODE_EXPORTED_FFI_LEN] = wcol_exec::ffi::memory::NODE_EXPORTED_FFI;
#[allow(dead_code)]
#[used]
static KEEP_ITERATIVE_FFI: [wcol_exec::ffi::memory::FfiSymbol; 6] =
    wcol_exec::ffi::kmeans::ITERATIVE_COORDINATOR_FFI;
#[allow(dead_code)]
#[used]
static KEEP_JSON_FFI: [wcol_exec::ffi::memory::FfiSymbol; 2] = wcol_exec::ffi::json::JSON_FFI;
#[allow(dead_code)]
#[used]
static KEEP_PLAN_FFI: [wcol_plan::plan::host_ffi::FfiSymbol;
    wcol_plan::plan::host_ffi::EXPORTED_FFI_LEN] = wcol_plan::plan::host_ffi::EXPORTED_FFI;
