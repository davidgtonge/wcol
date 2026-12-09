//! Plan values: the planner fills these in, programs carry them on the wire, and the tasks'
//! kernels run them. They are not SQL.

use crate::ops::query::float_key::float_key;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl CmpOp {
    pub fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }
}

/// A value: a predicate's literal, or a range split's bound. Floats are IEEE-754 bits so the
/// plan stays comparable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Literal {
    Int(i64),
    Float(u64),
    Text(String),
}

impl Literal {
    pub fn float(value: f64) -> Self {
        Self::Float(value.to_bits())
    }

    /// Values of one kind in sort order: floats in [`float_key`] order, text by bytes. Values
    /// of different kinds compare equal.
    pub fn cmp_value(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => {
                float_key(f64::from_bits(*a)).cmp(&float_key(f64::from_bits(*b)))
            }
            (Self::Text(a), Self::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    pub column: u32,
    pub op: CmpOp,
    pub value: Literal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Predicate {
    Compare(Compare),
    IsNull {
        column: u32,
    },
    IsNotNull {
        column: u32,
    },
    Like {
        column: u32,
        pattern: String,
        negated: bool,
    },
    In {
        column: u32,
        values: Vec<Literal>,
        negated: bool,
    },
}

impl Predicate {
    pub fn column(&self) -> u32 {
        match self {
            Self::Compare(Compare { column, .. })
            | Self::IsNull { column }
            | Self::IsNotNull { column }
            | Self::Like { column, .. }
            | Self::In { column, .. } => *column,
        }
    }
}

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
    /// the chunk. Scanner v2 sizes its page arena from it.
    pub uncompressed: u64,
    /// The encodings the chunk's data pages may use, as scanner v2's footer has them
    /// (`wcol_scanner_v2::footer::Chunk::encodings`): the same on every read of the chunk.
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
