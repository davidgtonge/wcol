//! The Wasm exports. Each build keeps the tables it links alive: both keep
//! [`memory::NODE_EXPORTED_FFI`] and [`pool::STREAM_POOL_FFI`], and with `kmeans`
//! `pool::resident::RESIDENT_FFI`; the coordinator also keeps `json::JSON_FFI`, and with
//! `kmeans` `kmeans::ITERATIVE_COORDINATOR_FFI`.

#![expect(unsafe_code, reason = "the exports read what the host's pointers name")]

#[cfg(target_arch = "wasm32")]
mod allocator;
#[cfg(feature = "coordinator")]
pub mod json;
/// The coordinator's k-means rounds. The node links only the resident's exports: a node
/// exporting these would look to its host like a coordinator missing its planner.
#[cfg(all(feature = "coordinator", feature = "kmeans"))]
pub mod kmeans;
pub mod memory;
pub mod pool;
