//! Everything `wcol-engine-v2` uses from this crate, and the only way it reaches in
//! (`wcol-reducer-v2/docs/v2-host.md`). One file, so the boundary between the two hosts can be
//! read in one place; cut-over removes what only the old host needed.

pub mod error {
    pub use crate::error::{clear_last_error, set_last_error, WcolError, WcolResult};
}

pub mod ffi {
    pub use crate::exec::runtime::ffi::FfiSymbol;
}

/// The old host, which the stream pool runs as one of its drivers until cut-over.
pub mod graph {
    pub use crate::exec::graph_host::shared_spill_budget;
    pub use crate::exec::wcol_session::{open_wcol_plan_shared, plan_operator, WcolSession};
}

pub mod ir {
    pub use crate::ir::{AggKind, CatalogColumn, ColumnKind, Predicate, Scalar, SortKey};
}

/// The scan task's test fragment and catalog.
#[cfg(feature = "test-fixtures")]
pub mod fixtures {
    pub use crate::program::scan_v2::fixtures::{catalog, two_row_groups};
}

pub mod program {
    pub use crate::ops::iterative::KMeansConfig;
    pub use crate::program::codec;
    pub use crate::program::coordinator::{
        encode_coordinator_program, encode_coordinator_steps, encode_finalize_program,
        encode_shard_export_program, ExportColumn,
    };
    pub use crate::program::fragment::{decode_scan_v2, encode_scan_v2, read_var_list};
    pub use crate::program::stream_program::{
        encode_catalog, encode_wcs_partial_reduce_program, plan_header, PlanCursor, OP_FINALISE_V2,
        OP_HASH_REDUCER_V2, OP_PAGE_COMPACT, OP_SCAN_V2,
    };
    pub use crate::program::to_ir;
    pub use crate::program::types::{
        AggExpr, AggKind, ClaimUnit, CmpOp, Compare, Literal, Predicate, SortKey, SortTarget,
    };
    pub use crate::program::{
        decode_coordinator_steps, decode_hash_reducer_program, decode_page_copy,
        decode_schema_inputs, encode_hash_reducer_body, encode_hash_reducer_program,
        encode_schema_inputs, CoordinatorStep, CopiedChunk, CopiedRowGroup, FragmentError,
        FragmentStep, HashReducerProgram, IngestGroup, IngestGroupChunk, NodeFragment,
        PageCopyProgram, PartitionInput,
    };
}

pub mod predicate {
    pub use crate::ops::query::batch::{to_meta, to_spec};
}

pub mod query {
    pub use crate::ops::finalize::push_wide_integer_column;
    pub use crate::ops::query::batch::text_hash;
    pub use crate::ops::query::batch::{
        clear_spill_boundaries, last_spill_runs, publish_reducer_v2_spill, BatchFilter, BatchQuery,
    };
    pub use crate::ops::query::float_key::{float_key, key_to_f64};
    pub use crate::ops::query::hll::Hll;
    pub use crate::ops::query::physical_type::is_float;
    pub use crate::ops::query::{
        distinct_column, hashes_text_distinct, kind_tag, PartialAggSpec, PartialGroup,
        PartialKeyPart, PartialSnapshot, PartialStat, SelectionMask, KIND_APPROX_DISTINCT,
    };
}

/// What a task's row output is built from: the projection, the top-k, the row egress and
/// ingress, the range split, the Parquet encoders, and the resident k-means.
pub mod rows {
    pub use crate::exec::operators::{RowBatchWcsEgress, RowBatchWcsIngress};
    pub use crate::formats::parquet::{
        export_sink_columns, sink_columns, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn,
        PartitionedParquetEncode,
    };
    pub use crate::ops::iterative::resident::ResidentExec;
    pub use crate::ops::sort::sort_rows;
    pub use crate::ops::{
        split_owned_batch, BatchPartitionPlan, ProjectOp, RangePartitionPlan, TopKOp,
    };
}

/// What scanner v2 reads with: its sizing and footer, claims, and row ids.
pub mod scan {
    pub use crate::ops::parquet_source::{CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};
    pub use crate::program::row_id::{row_id, RowPosition};
    pub use crate::program::scan_v2::{
        chunk_columns, dictionary_copy_bytes, fragment_footer, groups_footer, scan_config,
        FragmentFooter, Scan, ScanV2, ScanV2Error,
    };
}

pub mod spill {
    pub use crate::spill::{
        decode_run_put_open, decode_run_read_open, encode_run_put_open, encode_run_read_open,
        reducer_spill_session, run_object_key, RunPutPlan, RunReadPlan, RUN_PART_BYTES,
        SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
    };
}

pub mod stream {
    pub use crate::exec::partial_state_to_wcs_bytes;
    pub use crate::stream::core::Action;
    pub use crate::stream::partials::{partial_snapshot_from_wire, partial_state_payloads};
    pub use crate::stream::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};
    pub use crate::stream::{
        utf8_span, DictEntries, DictionaryValues, OwnedWcolBatch, WcolBatch, WcolColumn,
    };
}
