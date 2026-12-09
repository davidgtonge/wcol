//! The Wasm exports. Each build keeps the tables it links alive: both keep
//! [`memory::NODE_EXPORTED_FFI`] and [`pool::STREAM_POOL_FFI`]; the coordinator also keeps
//! `kmeans::ITERATIVE_COORDINATOR_FFI` and `json::JSON_FFI`.

#[cfg(feature = "coordinator")]
pub mod json;
#[cfg(feature = "coordinator")]
pub mod kmeans;
pub mod memory;
pub mod pool;
