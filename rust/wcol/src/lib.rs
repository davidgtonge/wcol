//! WCOL unified streaming engine.

#![deny(unused, dead_code)]

pub use wcol_engine::error;
pub use wcol_engine::exec;
pub use wcol_engine::formats;
pub use wcol_engine::ir;
pub use wcol_engine::ops;
pub use wcol_engine::program;
pub use wcol_engine::stream;
pub use wcol_plan::plan;

/// Keep engine and planner C exports in the cdylib. Copying the pointer tables
/// emits relocations so `--gc-sections` does not drop `no_mangle` symbols that
/// live in the rlib dependencies.
#[allow(dead_code)]
#[used]
static KEEP_ENGINE_FFI: [wcol_engine::exec::runtime::ffi::FfiSymbol;
    wcol_engine::exec::runtime::ffi::NODE_EXPORTED_FFI_LEN] =
    wcol_engine::exec::runtime::ffi::NODE_EXPORTED_FFI;
#[allow(dead_code)]
#[used]
static KEEP_ITERATIVE_FFI: [wcol_engine::exec::runtime::ffi::FfiSymbol; 6] =
    wcol_engine::exec::runtime::ffi::ITERATIVE_COORDINATOR_FFI;
#[allow(dead_code)]
#[used]
static KEEP_PLAN_FFI: [wcol_plan::plan::host_ffi::FfiSymbol;
    wcol_plan::plan::host_ffi::EXPORTED_FFI_LEN] = wcol_plan::plan::host_ffi::EXPORTED_FFI;

pub use error::{WcolError, WcolResult};

pub use exec::runtime::{encode_frame, Operator, WcolStreamItem, FRAME_DATA_BATCH, FRAME_END};
#[cfg(not(target_arch = "wasm32"))]
pub use formats::parquet::open_plan;
pub use formats::parquet::{Leaf, ParquetEncode, ParquetEncodeConfig, Plan};
pub use ir::CatalogColumn;
pub use ops::query::SelectionMask;
pub use plan::columns_for_sql;
pub use stream::OwnedWcolBatch;
pub use wcol_engine::spill;
