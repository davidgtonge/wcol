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
