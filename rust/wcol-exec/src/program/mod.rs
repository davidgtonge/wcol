//! Wire contract for the node and the coordinator. No SQL text and no planner.

pub mod aggregates;
pub mod codec;
pub mod coordinator;
pub mod hash_reducer;
pub mod ingest;
pub mod page_copy;
pub mod row_id;
pub mod scan;
pub mod stream_program;
pub mod types;

pub use coordinator::{decode_coordinator_steps, CoordinatorStep, ExportColumn};
pub use hash_reducer::{
    decode_hash_reducer_program, decode_schema_inputs, encode_hash_reducer_body,
    encode_schema_inputs, HashReducerProgram,
};
pub use ingest::{IngestGroup, IngestGroupChunk};
pub use page_copy::{
    decode_page_copy, encode_page_copy, CopiedChunk, CopiedRowGroup, PageCopyProgram,
    MAX_COPY_INPUTS,
};
pub use scan::{
    groups_footer, scan_bytes, scan_config, size_scan, Reads, ScanFooter, ScanV2, ScanV2Error,
    SCAN_BYTES_LIMIT,
};
pub use stream_program::PlanCursor;
pub use types::{ClaimUnit, FetchRequest, LogicalRead, NodeId};
