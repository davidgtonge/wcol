//! Query planning and placement (Rust-owned).

mod column_types;
#[cfg(feature = "csv")]
pub mod csv;
#[cfg(feature = "delta")]
pub mod delta_table;
mod derived_keys;
pub mod execution_graph;
mod fingerprint_keys;
#[cfg(feature = "native")]
pub mod held;
pub mod host_ffi;
#[cfg_attr(not(feature = "iceberg"), path = "no_iceberg_append.rs")]
pub mod iceberg_append;
#[cfg(feature = "iceberg")]
mod iceberg_deletes;
#[cfg_attr(not(feature = "iceberg"), path = "no_iceberg.rs")]
pub mod iceberg_table;
pub mod job;
pub mod job_plan;
mod join_plan;
#[cfg(feature = "iceberg")]
mod lake_files;
pub mod late_rows;
mod logical;
mod made;
mod made_rows;
pub mod output_plan;
pub mod parquet_concat;
pub mod physical_plan;
mod query_dispatch;
mod range_sample;
mod range_sort;
mod refusal;
pub mod result;
mod scans;
mod sources;
mod sql_parser;
mod subquery;
mod table_files;
mod union_table;
#[cfg(feature = "vortex")]
pub mod vortex;

pub use execution_graph::{
    ExecutionGraph, ExecutionPlan, ExecutionTask, RootOutputKind, SlotId, TaskProgram,
};
pub use parquet_concat::{chunk_stats, concat_program, concat_program_from_footers};
pub use physical_plan::{
    lower_to_physical, CrossSlot, HashKeys, LeafStats, Merge, ParquetMetadataCatalog, Partitioning,
    PhysicalPlannerConfig, Reducers, ScanPlan, Shape, Sink, WcolPhysicalPlan,
};
#[cfg(feature = "native")]
pub use sql_parser::ResultType;
pub use table_files::TableFile;
