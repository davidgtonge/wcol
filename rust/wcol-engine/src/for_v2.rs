//! Everything `wcol-engine-v2` uses from this crate, and the only way it reaches in
//! (`wcol-reducer-v2/docs/v2-host.md`). One file, so the boundary between the two hosts can be
//! read in one place; cut-over removes what only the old host needed.

pub mod error {
    pub use crate::exec::runtime::ffi::{clear_last_error, set_last_error};
    pub use wcol_data::error::{WcolError, WcolResult};
}

pub mod ffi {
    pub use crate::exec::runtime::ffi::FfiSymbol;
}

pub mod ir {
    pub use wcol_data::catalog::{CatalogColumn, ColumnKind};
}

/// The scan task's test fragment and catalog.
#[cfg(feature = "test-fixtures")]
pub mod fixtures {
    pub use crate::program::scan_v2::fixtures::{catalog, two_row_groups};
}

pub mod program {
    pub use crate::ops::iterative::KMeansConfig;
    pub use crate::program::codec;
    pub use crate::program::coordinator::{encode_coordinator_steps, ExportColumn};
    pub use crate::program::scan_v2::{decode_scan_v2, encode_scan_v2};
    pub use crate::program::stream_program::{
        encode_catalog, plan_header, plan_operator, PlanCursor, OP_FINALISE_V2, OP_HASH_REDUCER_V2,
        OP_PAGE_COMPACT, OP_SCAN_V2,
    };
    pub use crate::program::types::{
        check_aggregates, AggExpr, AggKind, ClaimUnit, CmpOp, Compare, Literal, Predicate, SortKey,
        SortTarget,
    };
    pub use crate::program::{
        decode_coordinator_steps, decode_hash_reducer_program, decode_page_copy,
        decode_schema_inputs, encode_hash_reducer_body, encode_schema_inputs, CoordinatorStep,
        CopiedChunk, CopiedRowGroup, HashReducerProgram, IngestGroup, IngestGroupChunk,
        PageCopyProgram,
    };
}

pub mod predicate {
    pub use crate::ops::query::batch::{to_meta, to_spec};
}

pub mod query {
    pub use crate::ops::query::batch::text_hash;
    pub use crate::ops::query::batch::BatchFilter;
    pub use crate::ops::query::float_key::{float_key, key_to_f64};
    pub use crate::ops::query::hll::Hll;
    pub use crate::ops::query::{
        distinct_column, hashes_text_distinct, kind_tag, KIND_APPROX_DISTINCT,
    };
    pub use crate::ops::sort::{push_wide_integer_column, RowSortKey};
    pub use wcol_data::SelectionMask;
    pub use wcol_parquet::physical_type::is_float;
}

/// What a task's row output is built from: the projection, the top-k, the row egress and
/// ingress, the range split, the Parquet encoders, and the resident k-means.
pub mod rows {
    pub use crate::formats::parquet::PartitionedParquetEncode;
    pub use crate::ops::iterative::resident::ResidentExec;
    pub use crate::ops::sort::{rows_by_id, sort_rows};
    pub use crate::ops::{split_owned_batch, ProjectOp, RangePartitionPlan, TopKOp};
    pub use crate::program::coordinator::export_sink_columns;
    pub use wcol_data::{RowBatchWcsEgress, RowBatchWcsIngress};
    pub use wcol_parquet::{sink_columns, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
}

/// What scanner v2 reads with: its sizing and footer, claims, and row ids.
pub mod scan {
    pub use crate::program::row_id::{row_id, RowPosition};
    pub use crate::program::scan_v2::{
        chunk_columns, dictionary_copy_bytes, groups_footer, scan_config, ScanFooter, ScanV2,
        ScanV2Error,
    };
    pub use crate::program::types::{CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};
}

pub mod spill {
    pub use crate::spill::{
        decode_run_put_open, decode_run_read_open, encode_run_put_open, encode_run_read_open,
        reducer_spill_session, run_object_key, RunPutPlan, RunReadPlan, RUN_PART_BYTES,
        SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
    };
}

pub mod stream {
    pub use wcol_data::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};
    pub use wcol_data::{
        utf8_span, DictEntries, DictionaryValues, OwnedWcolBatch, WcolBatch, WcolColumn,
    };
}
