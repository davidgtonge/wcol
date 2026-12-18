//! Plan values: the planner fills these in, programs carry them on the wire, and the tasks'
//! kernels run them. They are not SQL.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
    CountDistinct,
    ApproxDistinct,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggExpr {
    pub kind: AggKind,
    /// `None` only for `COUNT(*)`, which alone has none (see [`check_aggregates`]).
    pub column: Option<u32>,
    /// Constant added to the column before aggregating, as in `SUM(col + 3)`. Zero otherwise.
    pub offset: i8,
}

/// A value computed from two aggregates' final values, each an index into the aggregates:
/// `base`'s plus `factor` times `times`'s, exactly, and NULL where `base`'s is. The planner
/// computes `SUM(x + k)` so, as `SUM(x) + k * COUNT(x)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AddMultiple {
    pub base: u32,
    pub times: u32,
    pub factor: i64,
}

/// A value computed for each group from its final values, numbered after the aggregates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupValue {
    /// From two aggregates ([`AddMultiple`]).
    AddMultiple(AddMultiple),
    /// A key the planner left out of the group key, since the key at position `key` decides
    /// it: that key's value plus `delta`, NULL where it is. The planner leaves one out only
    /// where the key's statistics prove no sum passes the key's width, as the scan would have
    /// checked; a sum past `i64` still fails here.
    KeyPlus { key: u32, delta: i64 },
    /// A constant key the planner left out of the group key: the same integer in every group.
    Constant(i64),
}

/// Each aggregate but `COUNT(*)` names its column, and `COUNT(*)` names none.
pub fn check_aggregates(aggregates: &[AggExpr]) -> Result<(), String> {
    match aggregates
        .iter()
        .find(|agg| (agg.kind == AggKind::CountStar) != agg.column.is_none())
    {
        Some(agg) if agg.column.is_none() => Err(format!("{:?} needs a column", agg.kind)),
        Some(agg) => Err(format!("{:?} takes no column", agg.kind)),
        None => Ok(()),
    }
}

/// What a sort key refers to. An aggregate ordinal is an output of the child
/// aggregate, not a scan column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortTarget {
    Column(u32),
    Aggregate(u32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortKey {
    pub target: SortTarget,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteSpan {
    pub offset: u64,
    pub length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchPiece {
    pub fetch_id: u32,
    /// Byte offset within the coalesced fetch (`fetch.offset + fetch_offset`).
    pub fetch_offset: u64,
    /// Byte offset within this logical read.
    pub read_offset: u64,
    pub length: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalRead {
    pub id: u32,
    pub scan: u32,
    pub node: NodeId,
    pub object_id: String,
    pub row_group: u32,
    pub column: u32,
    pub offset: u64,
    pub length: u64,
    pub dictionary: bool,
    /// Parquet compression codec of the column chunk this read belongs to.
    pub codec: i32,
    /// The column chunk's pages once decompressed, headers included: the same on every read of
    /// the chunk. The scanner sizes its page arena from it.
    pub uncompressed: u64,
    /// The encodings the chunk's data pages may use, as the scanner's footer has them
    /// (`wcol_parquet::footer::Chunk::encodings`): the same on every read of the chunk.
    pub encodings: Option<u64>,
    /// Its chunk's dictionary page's bytes on disk, header included: from the chunk's start to
    /// its first data page; `None` without one. The same on every read of the chunk.
    pub dictionary_bytes: Option<u64>,
    /// Primary fetch (first piece). Prefer [`Self::pieces`] for byte coverage.
    pub fetch_id: u32,
    pub pieces: Vec<FetchPiece>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchRequest {
    pub id: u32,
    pub node: NodeId,
    pub object_id: String,
    pub offset: u64,
    pub length: u64,
    pub logical_reads: Vec<u32>,
}

/// Scan work one scan claims at run time: row groups whose fetches serve no other unit.
/// A claimed unit is decoded by exactly that scan; the others skip it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimUnit {
    pub id: u32,
    pub row_groups: Vec<u32>,
}

/// The host read source that hands out units of scan work: each read returns the next
/// unit's id (`u32`, little endian) for this scan, or [`NO_UNIT`] when none is left.
pub const CLAIM_SOURCE: u16 = u16::MAX;
pub const NO_UNIT: u32 = u32::MAX;
/// A scan's claim tickets, apart from its read tickets.
pub const CLAIM_TICKETS: std::ops::Range<u32> = 0x2000_0000..0x4000_0000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeGroup {
    pub object_id: String,
    pub row_group: u32,
    pub rows: u64,
    pub columns: Vec<u32>,
    pub reads: Vec<u32>,
}
