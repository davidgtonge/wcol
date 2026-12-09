//! Per-node execution fragment extracted from a [`WcolPhysicalPlan`], and the hash reducer
//! program's wire.
//!
//! A fragment is everything one worker slot needs to run its part of a query: the row groups it
//! decodes, the plan's fetches and the reads they satisfy, and the operator steps in plan order.
//! It carries no SQL and no footer: column chunk codecs travel on the reads. The planner hands it
//! to the v2 scan task, which encodes its own program from it.

use crate::error::{WcolError, WcolResult};
use crate::ir::CatalogColumn;
use crate::ir::Scalar;
use crate::program::codec::{
    decode_agg, encode_agg, push_u32, push_u64, push_var, read_list, read_var, read_var_u32,
    LogicalWireError,
};
use crate::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::program::scan_v2::{Scan, ScanV2};
use crate::program::stream_program::{encode_catalog, PlanCursor};
use crate::program::types::{
    AggExpr, ClaimUnit, DecodeGroup, FetchRequest, LogicalRead, NodeId, Predicate, SortKey,
};

/// What one worker slot runs: reads, fetches, and operator steps in plan order.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeFragment {
    pub node: NodeId,
    pub decode: Vec<DecodeGroup>,
    pub logical_reads: Vec<LogicalRead>,
    pub fetches: Vec<FetchRequest>,
    pub steps: Vec<FragmentStep>,
    /// Operator id that produces this node's exchange output (partial rows or PWCL).
    pub output_op: u32,
    /// Coordinator limit and ordering that the partial header carries to the merge.
    pub tail: FragmentTail,
    /// Whole-fetch reads in flight at once on this node.
    pub fetch_depth: u32,
    /// ReadAt source (index into the job's sources) of the one object this node reads.
    pub source: u16,
    /// Column the scan fills with each row's [`row_id`](crate::program::row_id) (a late
    /// materialization pass reads rows back by it). `None`: no such column.
    pub row_id: Option<u32>,
    /// The scanner this node scans with, and scanner v2's sized settings.
    pub scan: Scan,
    /// Empty: decode every group in `decode`. Otherwise every unit of work this node could
    /// run (`decode` holds their groups), and it decodes only the units the coordinator gives it.
    pub claim_units: Vec<ClaimUnit>,
    /// The ids of the units planned for this node, in order: its queue on the coordinator.
    pub own_units: Vec<u32>,
}

/// The coordinator's `Limit` and group ordering, as today's partial header records them.
///
/// `final_aggregate` is true when this fragment is the only partial: the planner emitted no
/// later merge. `rank_aggregate` is the count aggregate a final top-k orders by. A partial
/// that another node will merge leaves `rank_aggregate` empty and emits every group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FragmentTail {
    pub skip: u64,
    pub fetch: Option<u64>,
    pub order_groups_by_count: bool,
    pub final_aggregate: bool,
    pub rank_aggregate: Option<u32>,
}

/// What a hash partition step splits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartitionInput {
    /// The scan's rows, routed by these source columns.
    Rows { keys: Vec<u32> },
    /// The partial states of the scan's aggregate (a combiner). Each exchange key is
    /// `(position in the partial key, source column)`: the source column is hashed with the
    /// value, so a partial row routes where its raw rows would.
    Partials { keys: Vec<(u32, u32)> },
}

#[derive(Clone, Debug, PartialEq)]
pub enum FragmentStep {
    Filter(Vec<Predicate>),
    Project(Vec<u32>),
    PartialAggregate {
        group_by: Vec<u32>,
        aggregates: Vec<AggExpr>,
    },
    TopK {
        keys: Vec<SortKey>,
        n: u64,
    },
    /// This node writes its own Parquet part. No coordinator merges the rows.
    Parquet {
        target_row_group_rows: u32,
        /// Output ordinals. Empty is one file. Non-empty is a host demux.
        partition_columns: Vec<u32>,
    },
    /// Route each output row by `hash(keys) % partitions` and emit one WCS stream per partition.
    /// The scan still runs once. A reducer owns one partition.
    HashPartition {
        input: PartitionInput,
        partitions: u32,
        hash_version: u32,
    },
    /// Range-partition rows for distributed global sort export.
    RangePartition {
        keys: Vec<SortKey>,
        partitions: u32,
        /// `partitions - 1` interior split keys in global sort order.
        splits: Vec<Vec<Scalar>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentError {
    NoNodeWork,
    MissingRead {
        read: u32,
    },
    /// A read of a column chunk whose codec, sizes or encodings differ from another read of it.
    SplitChunk {
        read: u32,
    },
    /// A combiner exchanges on a column its partial key does not hold.
    ExchangeKeyNotGrouped {
        column: u32,
    },
    Wire(LogicalWireError),
}

impl From<LogicalWireError> for FragmentError {
    fn from(err: LogicalWireError) -> Self {
        Self::Wire(err)
    }
}

impl std::fmt::Display for FragmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoNodeWork => write!(f, "plan has no node work"),
            Self::MissingRead { read } => write!(f, "fragment does not carry logical read {read}"),
            Self::SplitChunk { read } => {
                write!(
                    f,
                    "logical read {read} disagrees with its chunk's other read"
                )
            }
            Self::ExchangeKeyNotGrouped { column } => {
                write!(
                    f,
                    "exchange key column {column} is not part of the partial key"
                )
            }
            Self::Wire(err) => write!(f, "node fragment wire: {err:?}"),
        }
    }
}

impl NodeFragment {
    /// The scan's [`IngestGroup`]s, one chunk per column per row group. A dictionary page planned as its own read is folded into its column's chunk.
    pub fn ingest_groups(&self) -> Result<Vec<IngestGroup>, FragmentError> {
        let mut out = Vec::with_capacity(self.decode.len());
        for group in &self.decode {
            let mut chunks: Vec<IngestGroupChunk> = Vec::with_capacity(group.reads.len());
            for read_id in &group.reads {
                let read = self
                    .logical_reads
                    .iter()
                    .find(|read| read.id == *read_id)
                    .ok_or(FragmentError::MissingRead { read: *read_id })?;
                let length = u32::try_from(read.length).unwrap_or(u32::MAX);
                if let Some(chunk) = chunks.iter_mut().find(|chunk| chunk.column == read.column) {
                    // Dictionary page and data pages of one column chunk: one contiguous span.
                    let same_chunk = (
                        chunk.codec,
                        chunk.uncompressed,
                        chunk.encodings,
                        chunk.dictionary_bytes,
                    ) == (
                        read.codec,
                        read.uncompressed,
                        read.encodings,
                        read.dictionary_bytes,
                    );
                    if !same_chunk {
                        return Err(FragmentError::SplitChunk { read: read.id });
                    }
                    let start = chunk.offset.min(read.offset);
                    let end =
                        (chunk.offset + u64::from(chunk.length)).max(read.offset + read.length);
                    chunk.offset = start;
                    chunk.length = u32::try_from(end - start).unwrap_or(u32::MAX);
                    chunk.dict_encoded |= read.dictionary;
                    continue;
                }
                chunks.push(IngestGroupChunk {
                    column: read.column,
                    offset: read.offset,
                    codec: read.codec,
                    length,
                    dict_encoded: read.dictionary,
                    uncompressed: read.uncompressed,
                    encodings: read.encodings,
                    dictionary_bytes: read.dictionary_bytes,
                });
            }
            out.push(IngestGroup {
                row_group: group.row_group,
                rows: group.rows,
                chunks,
            });
        }
        Ok(out)
    }
}

/// The body of a hash reducer program, after its opcode, as [`decode_hash_reducer_program`]
/// reads it: the same for both reducers.
pub fn encode_hash_reducer_body(program: &HashReducerProgram, out: &mut Vec<u8>) {
    let HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        rank,
        group_budget,
        spill,
        emit_aggregates,
    } = program;
    push_u32(out, *producer_count);
    encode_schema_inputs(out, catalog, group_by, aggregates);
    push_u64(out, *skip);
    match fetch {
        Some(fetch) => {
            out.push(1);
            push_u64(out, *fetch);
        }
        None => out.push(0),
    }
    push_u32(out, rank.unwrap_or(u32::MAX));
    push_u64(out, *group_budget);
    match spill {
        Some((target, partition)) => {
            out.push(1);
            push_u64(out, *target);
            push_u32(out, *partition);
        }
        None => out.push(0),
    }
    if let Some(aggs) = emit_aggregates {
        out.push(1);
        let mut encoded = Vec::new();
        push_u32(&mut encoded, aggs.len() as u32);
        for agg in aggs {
            encode_agg(agg, &mut encoded);
        }
        push_u32(out, encoded.len() as u32);
        out.extend_from_slice(&encoded);
    }
}

/// What a partials' schema is derived from: the catalog, the group by and the aggregates. Hash
/// reducer programs and the v2 host's programs carry them the same way.
pub fn encode_schema_inputs(
    out: &mut Vec<u8>,
    catalog: &[CatalogColumn],
    group_by: &[u32],
    aggregates: &[AggExpr],
) {
    encode_catalog(out, catalog);
    push_u32(out, group_by.len() as u32);
    for column in group_by {
        push_u32(out, *column);
    }
    let mut encoded_aggs = Vec::new();
    push_u32(&mut encoded_aggs, aggregates.len() as u32);
    for agg in aggregates {
        encode_agg(agg, &mut encoded_aggs);
    }
    push_u32(out, encoded_aggs.len() as u32);
    out.extend_from_slice(&encoded_aggs);
}

/// The schema inputs [`encode_schema_inputs`] wrote.
pub fn decode_schema_inputs(
    cur: &mut PlanCursor<'_>,
) -> WcolResult<(Vec<CatalogColumn>, Vec<u32>, Vec<AggExpr>)> {
    let catalog = cur.catalog()?;
    let group_by = cur.list(PlanCursor::u32)?;
    let agg_bytes = cur.u32()? as usize;
    let mut agg_cur = cur.bytes(agg_bytes)?;
    let aggregates = read_list(&mut agg_cur, decode_agg)
        .map_err(|err| WcolError::msg(format!("aggregate: {err:?}")))?;
    if !agg_cur.is_empty() {
        return Err(WcolError::from("trailing bytes in aggregates"));
    }
    Ok((catalog, group_by, aggregates))
}

/// A hash reducer's settings, as [`encode_hash_reducer_body`] writes them.
#[derive(Clone, Debug)]
pub struct HashReducerProgram {
    pub producer_count: u32,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    pub skip: u64,
    pub fetch: Option<u64>,
    pub rank: Option<u32>,
    pub group_budget: u64,
    /// The spill target and the partition, when spill is on.
    pub spill: Option<(u64, u32)>,
    /// When set, output frames are projected onto this aggregate list (the query's union
    /// schema) so complementary producers merge at the finaliser. `None` emits `aggregates`
    /// as `Schema::output` does today.
    pub emit_aggregates: Option<Vec<AggExpr>>,
}

/// The body of a hash reducer program, after its opcode: the same for both reducers.
pub fn decode_hash_reducer_program(cur: &mut PlanCursor<'_>) -> WcolResult<HashReducerProgram> {
    let producer_count = cur.u32()?;
    if producer_count == 0 {
        return Err(WcolError::from("hash reducer has no scan producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(cur)?;
    let skip = cur.u64()?;
    let fetch = match cur.u8()? {
        0 => None,
        _ => Some(cur.u64()?),
    };
    let rank = match cur.u32()? {
        u32::MAX => None,
        rank => Some(rank),
    };
    let group_budget = cur.u64()?;
    let spill = match cur.u8()? {
        0 => None,
        _ => Some((cur.u64()?, cur.u32()?)),
    };
    let emit_aggregates = match cur.optional_u8()? {
        None => None,
        Some(1) => {
            let agg_bytes = cur.u32()? as usize;
            let mut agg_cur = cur.bytes(agg_bytes)?;
            let aggs = read_list(&mut agg_cur, decode_agg)
                .map_err(|err| WcolError::msg(format!("emit aggregate: {err:?}")))?;
            if !agg_cur.is_empty() {
                return Err(WcolError::from("trailing bytes in emit aggregates"));
            }
            Some(aggs)
        }
        Some(_) => return Err(WcolError::from("unknown hash reducer emit tag")),
    };
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after hash reducer"));
    }
    Ok(HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        rank,
        group_budget,
        spill,
        emit_aggregates,
    })
}

pub fn encode_scan_v2(v2: &ScanV2, out: &mut Vec<u8>) {
    push_var(out, v2.page_bytes);
    push_var(out, v2.dictionary_bytes);
    push_var(out, v2.string_bytes);
    push_var(out, u64::from(v2.window));
    push_var(out, v2.read_bytes);
    push_var(out, v2.gap_bytes);
}

pub fn decode_scan_v2(cur: &mut &[u8]) -> Result<ScanV2, LogicalWireError> {
    Ok(ScanV2 {
        page_bytes: read_var(cur)?,
        dictionary_bytes: read_var(cur)?,
        string_bytes: read_var(cur)?,
        window: read_var_u32(cur)?,
        read_bytes: read_var(cur)?,
        gap_bytes: read_var(cur)?,
    })
}

pub fn read_var_list<T>(
    cur: &mut &[u8],
    mut item: impl FnMut(&mut &[u8]) -> Result<T, LogicalWireError>,
) -> Result<Vec<T>, LogicalWireError> {
    let count = usize::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnexpectedEnd)?;
    // Every item is at least one byte, so a count beyond the input is corrupt.
    if count > cur.len() {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    (0..count).map(|_| item(cur)).collect()
}
