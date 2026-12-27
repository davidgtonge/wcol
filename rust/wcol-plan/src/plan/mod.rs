//! Query planning and placement (Rust-owned).

mod column_types;
#[cfg(feature = "csv")]
pub mod csv;
mod derived_keys;
mod distributed;
pub mod execution_graph;
mod fingerprint_keys;
#[cfg(feature = "native")]
pub mod held;
pub mod host_ffi;
#[cfg_attr(not(feature = "iceberg"), path = "no_iceberg_append.rs")]
pub mod iceberg_append;
#[cfg(feature = "iceberg")]
mod iceberg_deletes;
#[cfg(feature = "iceberg")]
mod iceberg_files;
#[cfg_attr(not(feature = "iceberg"), path = "no_iceberg.rs")]
pub mod iceberg_table;
pub mod job;
pub mod job_plan;
mod join_plan;
pub mod late_rows;
mod logical;
pub mod output_plan;
pub mod parquet_concat;
pub mod physical_plan;
mod query_dispatch;
mod range_sample;
mod range_sort;
mod refusal;
pub mod result;
mod scans;
mod sql_parser;
mod subquery;
mod table_files;
mod union_table;

pub use execution_graph::{
    ExecutionGraph, ExecutionPlan, ExecutionTask, RootOutputKind, SlotId, TaskProgram,
};
pub use parquet_concat::{chunk_stats, concat_program, concat_program_from_footers};
pub use physical_plan::{
    lower_to_physical, CrossSlot, FixedReducers, HashKeys, LeafStats, Merge,
    ParquetMetadataCatalog, Partitioning, PhysicalPlannerConfig, ScanPlan, Shape, Sink, Tables,
    WcolPhysicalPlan,
};
pub use query_dispatch::{plan_query_graph, plan_query_job, plan_sql, PlannedQuery};
#[cfg(feature = "native")]
pub use sql_parser::ResultType;
pub use table_files::TableFile;
