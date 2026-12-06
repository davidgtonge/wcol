//! Wire contract for the node and the coordinator. No SQL text and no planner.

pub mod codec;
pub mod coordinator;
pub mod fragment;
pub mod ingest;
pub mod page_copy;
pub mod row_id;
pub mod scan_task;
pub mod scan_v2;
pub mod stream_program;
pub mod to_ir;
pub mod types;

pub use coordinator::{
    decode_coordinator_steps, encode_coordinator_program, encode_finalize_program, CoordinatorStep,
    ExportColumn,
};
pub use fragment::{
    decode_hash_reducer_program, decode_node_fragment, decode_node_fragment_program,
    encode_hash_reducer_program, encode_node_fragment, encode_node_fragment_program, FragmentError,
    FragmentStep, FragmentTail, HashReducer, HashReducerProgram, HashReducerSpec, NodeFragment,
    PartitionInput,
};
pub use ingest::{
    decode_groups_from_ingest, dict_columns_from_ingest_groups, ingest_groups_from_plan,
    IngestGroup, IngestGroupChunk, IngestMemoryProfile,
};
pub use page_copy::{CopySegment, MergedColumnPlan, MergedRowGroupPlan};
pub use scan_task::{
    decode_scan_program, encode_scan_program, scan_program, Combine, RowSend, Rows, ScanOutput,
    ScanProgram, ScanProgramError, TopK,
};
pub use scan_v2::{
    fragment_footer, scan_bytes, scan_config, size_scan, FragmentFooter, ParquetScanner, Reads,
    Scan, ScanSource, ScanV2, ScanV2Error, SCAN_BYTES_LIMIT,
};
pub use stream_program::PlanCursor;
pub use types::{ClaimUnit, FetchRequest, LogicalRead, NodeId};
