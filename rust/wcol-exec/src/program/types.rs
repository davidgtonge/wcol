//! Plan values: the planner fills these in, programs carry them on the wire, and the tasks'
//! kernels run them. They are not SQL.

use std::num::NonZeroU64;
use wcol_data::date::add_days;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u32);

/// What an aggregate of a column computes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    CountDistinct,
    ApproxDistinct,
    /// A number's variance over the rows that hold it, or the covariance of a text column's
    /// pairs of floats: 0 of one row, NULL of none.
    VarPop,
    /// [`Self::VarPop`]'s, of a sample: over one less than the rows, NULL of fewer than two.
    VarSamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggExpr {
    /// `COUNT(*)`, which alone is of no column.
    CountStar,
    Of {
        kind: AggKind,
        column: u32,
        /// Constant added to the column before aggregating, as in `SUM(col + 3)`. Zero
        /// otherwise.
        offset: i8,
    },
}

/// What an aggregate's value is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggValue {
    /// A whole number, and never NULL.
    Count,
    /// A float, or NULL.
    Float,
    /// Of this column's type, or NULL.
    OfColumn(u32),
}

impl AggExpr {
    /// `kind` of `column`'s values as they are.
    pub fn of(kind: AggKind, column: u32) -> Self {
        Self::Of {
            kind,
            column,
            offset: 0,
        }
    }

    /// `None` for `COUNT(*)`.
    pub fn kind(self) -> Option<AggKind> {
        match self {
            Self::CountStar => None,
            Self::Of { kind, .. } => Some(kind),
        }
    }

    /// Whether it is `COUNT(*)` or a column's `COUNT`.
    pub fn is_count(self) -> bool {
        matches!(self.kind(), None | Some(AggKind::Count))
    }

    /// The column it reads.
    pub fn column(self) -> Option<u32> {
        match self {
            Self::CountStar => None,
            Self::Of { column, .. } => Some(column),
        }
    }

    /// The column whose values it counts, if it is a `COUNT(DISTINCT)`.
    pub fn distinct(self) -> Option<u32> {
        match self {
            Self::Of {
                kind: AggKind::CountDistinct,
                column,
                ..
            } => Some(column),
            _ => None,
        }
    }

    pub fn value(self) -> AggValue {
        let Self::Of { kind, column, .. } = self else {
            return AggValue::Count;
        };
        match kind {
            AggKind::Count | AggKind::CountDistinct | AggKind::ApproxDistinct => AggValue::Count,
            AggKind::Avg | AggKind::VarPop | AggKind::VarSamp => AggValue::Float,
            AggKind::Sum | AggKind::Min | AggKind::Max => AggValue::OfColumn(column),
        }
    }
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
    /// An expression over the group's keys and final values ([`Apply`]).
    Apply(Apply),
}

/// `left op right` of a group, NULL where a side is, but for AND and OR, which follow SQL's
/// three-valued logic. Integers stay exact, failing past `i128`; a comparison, AND or OR is a
/// truth, 1 or 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Apply {
    pub op: ValueOp,
    pub left: Operand,
    pub right: Operand,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueOp {
    Add,
    Sub,
    Mul,
    /// A float, of integers too, as DuckDB's `/` is: by zero, an infinity or NaN.
    Div,
    /// The square root of `left / right`, a float.
    RootDiv,
    /// `left` to `right` decimal places, `right` an integer, half away from zero: a float's as
    /// DuckDB's `round` does it; an integer is itself, to places of at least 0.
    Round,
    Compare(wcol_predicate::CmpOp),
    And,
    Or,
    /// `NULLIF`: `left`, or NULL where it equals `right`.
    NullIf,
    /// `COALESCE`: `left`, or `right` where it is NULL.
    Coalesce,
    /// `left + right` as an integer, what is past the point dropped.
    AddWhole,
    /// The DATE `right` days after DATE `left` ([`wcol_data::date::add_days`]).
    AddDays,
}

impl ValueOp {
    /// Whether its value is a float, of operands that are floats or not: a truth is not, a
    /// quotient is, a ROUND or NULLIF is as its first operand, and any other where either is.
    pub fn floats(self, left: bool, right: bool) -> bool {
        match self {
            ValueOp::Compare(_)
            | ValueOp::And
            | ValueOp::Or
            | ValueOp::AddWhole
            | ValueOp::AddDays => false,
            ValueOp::Div | ValueOp::RootDiv => true,
            ValueOp::Round | ValueOp::NullIf => left,
            ValueOp::Add | ValueOp::Sub | ValueOp::Mul | ValueOp::Coalesce => left || right,
        }
    }
}

/// What an [`Apply`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operand {
    /// The group key's part at this position.
    Key(u32),
    /// An index into the aggregates.
    Aggregate(u32),
    /// An index into the computed values before the one reading it.
    Computed(u32),
    Int(i64),
    /// An `f64`, by its bits.
    Float(u64),
}

/// A number an [`Apply`] reads or gives.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Num {
    Int(i128),
    Float(f64),
}

impl Num {
    fn float(self) -> f64 {
        match self {
            Num::Int(value) => value as f64,
            Num::Float(value) => value,
        }
    }
}

impl Apply {
    /// Its value for a group whose keys, aggregates and earlier values `read` gives, `None`
    /// for NULL. An integer past `i128` overflows.
    pub fn eval(
        self,
        read: impl Fn(Operand) -> Option<Num>,
    ) -> Result<Option<Num>, wcol_aggregate::agg::AggError> {
        use Num::{Float, Int};
        let value = |operand| match operand {
            Operand::Int(value) => Some(Int(value.into())),
            Operand::Float(bits) => Some(Float(f64::from_bits(bits))),
            operand => read(operand),
        };
        let (left, right) = (value(self.left), value(self.right));
        let (a, b) = match (left, right) {
            (Some(a), Some(b)) => (a, b),
            // A side that is false decides an AND, and one that is true an OR.
            _ => {
                let is = |want: bool| [left, right].contains(&Some(Int(want.into())));
                return Ok(match self.op {
                    ValueOp::And => is(false).then_some(Int(0)),
                    ValueOp::Or => is(true).then_some(Int(1)),
                    ValueOp::NullIf => left,
                    ValueOp::Coalesce => left.or(right),
                    _ => None,
                });
            }
        };
        if self.op == ValueOp::NullIf {
            return Ok(order(a, b).is_ne().then_some(a));
        }
        let int = |value: Option<i128>| {
            value
                .map(Int)
                .ok_or(wcol_aggregate::agg::AggError::Overflow)
        };
        Ok(Some(match (self.op, a, b) {
            (ValueOp::Add, Int(a), Int(b)) => int(a.checked_add(b))?,
            (ValueOp::Sub, Int(a), Int(b)) => int(a.checked_sub(b))?,
            (ValueOp::Mul, Int(a), Int(b)) => int(a.checked_mul(b))?,
            (ValueOp::Add, a, b) => Float(a.float() + b.float()),
            (ValueOp::Sub, a, b) => Float(a.float() - b.float()),
            (ValueOp::Mul, a, b) => Float(a.float() * b.float()),
            (ValueOp::Div, a, b) => Float(a.float() / b.float()),
            (ValueOp::RootDiv, a, b) => Float((a.float() / b.float()).sqrt()),
            (ValueOp::AddWhole, a, b) => Int((a.float() + b.float()) as i128),
            // A group holds no float as either.
            (ValueOp::AddDays, a, b) => int(whole(a)
                .zip(whole(b))
                .and_then(|(day, days)| Some(add_days(day, days)?.into())))?,
            (ValueOp::Round, Int(a), _) => Int(a),
            (ValueOp::Round, Float(x), places) => Float(round(x, places.float())),
            (ValueOp::Compare(op), a, b) => Int(i128::from(op.holds(order(a, b)))),
            (ValueOp::And, a, b) => Int(i128::from(a != Int(0) && b != Int(0))),
            (ValueOp::Or, a, b) => Int(i128::from(a != Int(0) || b != Int(0))),
            (ValueOp::Coalesce | ValueOp::NullIf, a, _) => a,
        }))
    }
}

/// `x` to `places` decimal places, before its point where negative, half away from zero, as
/// DuckDB's `round` does since its 2.0: after the point, of the value `x` holds, so 42.525, held
/// as a little less, gives 42.52. `x` itself where scaling it leaves no finite value, and 0
/// where a float holds no unit so large.
pub fn round(x: f64, places: f64) -> f64 {
    let scale = 10f64.powf(places.abs());
    let rounded = if places < 0.0 {
        if scale.is_infinite() && x.is_finite() {
            return 0.0;
        }
        (x / scale).round() * scale
    } else {
        let scaled = x * scale;
        let whole = scaled.trunc();
        // `scaled` is the product rounded: at a tie, the part it dropped says whether the
        // product lies short of it. Elsewhere both lie on one side of the tie.
        let short = (scaled - whole).abs() == 0.5 && x.mul_add(scale, -scaled) * scaled < 0.0;
        if short {
            whole / scale
        } else {
            scaled.round() / scale
        }
    };
    if rounded.is_finite() {
        rounded
    } else {
        x
    }
}

/// The integer `number` is, if 64 bits hold it.
fn whole(number: Num) -> Option<i64> {
    match number {
        Num::Int(value) => value.try_into().ok(),
        Num::Float(_) => None,
    }
}

/// How two numbers order: floats, or an integer and one, by [`float_order`].
fn order(a: Num, b: Num) -> std::cmp::Ordering {
    match (a, b) {
        (Num::Int(a), Num::Int(b)) => a.cmp(&b),
        (a, b) => float_order(a.float(), b.float()),
    }
}

/// Floats in DuckDB's order: NaN equal to NaN and above every other number, -0 equal to 0.
#[inline]
pub(crate) fn float_order(x: f64, y: f64) -> std::cmp::Ordering {
    x.partial_cmp(&y)
        .unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
}

/// Whether each of `computed` reads only keys below `keys`, aggregates below `aggregates`, and
/// values computed before it, and rounds to a literal number of places.
pub fn check_values(computed: &[GroupValue], keys: usize, aggregates: usize) -> bool {
    let aggregate = |index: u32| (index as usize) < aggregates;
    (0..).zip(computed).all(|(at, value)| {
        let reads = |operand| match operand {
            Operand::Key(key) => (key as usize) < keys,
            Operand::Aggregate(index) => aggregate(index),
            Operand::Computed(index) => index < at,
            Operand::Int(_) | Operand::Float(_) => true,
        };
        match *value {
            GroupValue::AddMultiple(m) => aggregate(m.base) && aggregate(m.times),
            GroupValue::KeyPlus { key, .. } => (key as usize) < keys,
            GroupValue::Constant(_) => true,
            GroupValue::Apply(Apply { op, left, right }) => {
                reads(left)
                    && (op != ValueOp::Round || matches!(right, Operand::Int(_)))
                    && reads(right)
            }
        }
    })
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
    pub order: KeyOrder,
}

/// How a sort key orders two values. Where NULLs go does not depend on the direction:
/// `descending` reverses present values only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyOrder {
    pub descending: bool,
    pub nulls_first: bool,
}

impl KeyOrder {
    /// SQL's defaults for `ASC` and `DESC`: NULLs last either way.
    pub const ASCENDING: Self = Self {
        descending: false,
        nulls_first: false,
    };
    pub const DESCENDING: Self = Self {
        descending: true,
        nulls_first: false,
    };
}

/// A column each row gains: `function` over the rows of its partition, those with its values of
/// `partition`'s columns, in `order`. Rows tied on `order` are peers, which a rank and the
/// default frame take as one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    /// The id of the column it adds.
    pub column: u32,
    pub function: WindowFunction,
    pub partition: Vec<u32>,
    /// Each key a column of the rows.
    pub order: Vec<SortKey>,
}

impl Window {
    /// The limit of a rank that has one: the rows it ranks past this do not go on.
    pub fn at_most(&self) -> Option<u64> {
        match self.function {
            WindowFunction::Rank { at_most, .. } => at_most,
            _ => None,
        }
    }

    /// The columns it reads: its partition's, its order's and its argument's.
    pub fn inputs(&self) -> impl Iterator<Item = u32> + '_ {
        let ordered = self.order.iter().filter_map(|key| match key.target {
            SortTarget::Column(column) => Some(column),
            SortTarget::Aggregate(_) => None,
        });
        let (argument, default) = match self.function {
            WindowFunction::Aggregate { of, .. } => (of.column(), None),
            WindowFunction::Shift {
                column, default, ..
            } => (Some(column), default),
            WindowFunction::Pick { column, .. } => (Some(column), None),
            WindowFunction::Rank { .. }
            | WindowFunction::PercentRank
            | WindowFunction::CumeDist
            | WindowFunction::Ntile { .. } => (None, None),
        };
        self.partition
            .iter()
            .copied()
            .chain(ordered)
            .chain(argument)
            .chain(default)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowFunction {
    /// Each row's `rank`. The rows ranked past `at_most` do not go on, and no window beside it
    /// reads them: each is a rank of the same partition and order. The planner limits one rank,
    /// alike wherever the query writes it, so no two limits beside each other differ.
    Rank { rank: Rank, at_most: Option<u64> },
    /// `(rank - 1) / (rows - 1)` of the row's partition, 0 where it has one row.
    PercentRank,
    /// How much of the row's partition is at or before its last peer.
    CumeDist,
    /// `NTILE(buckets)`: the row's place among `buckets` runs of its partition, in order, whose
    /// sizes differ by at most one row, the larger first.
    Ntile { buckets: NonZeroU64 },
    /// An aggregate over each row's frame.
    Aggregate { of: WindowAggregate, frame: Frame },
    /// `column`'s value at the row `by` places on in its partition, in the window's order:
    /// LAG's `by` is negative, LEAD's positive. Past the partition, column `default`'s at the
    /// row itself, NULL without one.
    Shift {
        column: u32,
        by: i64,
        default: Option<u32>,
    },
    /// `column`'s value at one row of each row's frame, NULL without that row.
    Pick {
        column: u32,
        row: Pick,
        frame: Frame,
    },
}

/// How a window numbers the rows of a partition from 1: each on its own, or peers alike, with a
/// gap after them or none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rank {
    RowNumber,
    Rank,
    DenseRank,
}

/// An aggregate a window has, with the column it is of. MIN and MAX take a row's value
/// ([`Pick`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowAggregate {
    CountStar,
    Count(u32),
    /// Exact, in `i128`, of integers: of a DECIMAL, its units.
    Sum(u32),
    /// A double, as the aggregate AVG is: of a DECIMAL, the average of its units over
    /// 10^`scale`, which is 0 for any other number.
    Avg {
        column: u32,
        scale: u8,
    },
}

impl WindowAggregate {
    /// `kind` of `column`, or `COUNT(*)` of neither, if a window has it.
    pub(crate) fn new(kind: Option<AggKind>, column: Option<u32>) -> Option<Self> {
        match (kind, column) {
            (None, None) => Some(Self::CountStar),
            (Some(AggKind::Count), Some(column)) => Some(Self::Count(column)),
            (Some(AggKind::Sum), Some(column)) => Some(Self::Sum(column)),
            (Some(AggKind::Avg), Some(column)) => Some(Self::Avg { column, scale: 0 }),
            _ => None,
        }
    }

    /// `None` for `COUNT(*)`.
    pub(crate) fn kind(self) -> Option<AggKind> {
        match self {
            Self::CountStar => None,
            Self::Count(_) => Some(AggKind::Count),
            Self::Sum(_) => Some(AggKind::Sum),
            Self::Avg { .. } => Some(AggKind::Avg),
        }
    }

    pub fn column(self) -> Option<u32> {
        match self {
            Self::CountStar => None,
            Self::Count(column) | Self::Sum(column) | Self::Avg { column, .. } => Some(column),
        }
    }
}

/// Its name in SQL.
impl std::fmt::Display for WindowAggregate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CountStar => "COUNT(*)",
            Self::Count(_) => "COUNT",
            Self::Sum(_) => "SUM",
            Self::Avg { .. } => "AVG",
        })
    }
}

/// The row of a frame a window takes its value from: its first or last; one with the least or
/// greatest value, NULLs aside, in a sort's order; or the first or last that has a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    First,
    Last,
    Least,
    Greatest,
    FirstPresent,
    LastPresent,
}

impl WindowFunction {
    /// The column its values are values of, if it takes them from one as they are.
    pub fn picks(&self) -> Option<u32> {
        match *self {
            Self::Shift { column, .. } | Self::Pick { column, .. } => Some(column),
            _ => None,
        }
    }
}

/// The rows of a row's partition its frame holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame {
    /// From the partition's first row to the row's last peer: ORDER BY's default, `RANGE
    /// BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
    Peers,
    /// `ROWS BETWEEN start AND end`: each bound the row this many places on from the row,
    /// back where negative, or the partition's edge without one (UNBOUNDED). Without ORDER BY a
    /// window's frame is its partition: both unbounded.
    Rows {
        start: Option<i64>,
        end: Option<i64>,
    },
}

impl Frame {
    /// The whole partition.
    pub const PARTITION: Self = Self::Rows {
        start: None,
        end: None,
    };
}

/// Scan work one scan claims at run time: members of what it reads (row groups, splits or parts),
/// each by its place in the scan's list, whose fetches serve no other unit. A claimed unit is
/// decoded by exactly that scan; the others skip it. So scans that share units list them alike.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimUnit {
    pub id: u32,
    pub members: Vec<u32>,
}

/// The host read source that hands out units of scan work: each read returns the next
/// unit's id (`u32`, little endian) for this scan, or [`NO_UNIT`] when none is left.
pub const CLAIM_SOURCE: u16 = u16::MAX;
pub const NO_UNIT: u32 = u32::MAX;
/// A scan's claim tickets, and those of its reads, apart from them.
pub const CLAIM_TICKETS: std::ops::Range<u32> = 0x2000_0000..0x4000_0000;
pub const READ_TICKETS: std::ops::Range<u32> = 0x6000_0000..0x8000_0000;

/// The ticket of `tickets` after `ticket`: the first again after the last.
pub(crate) fn ticket_after(ticket: u32, tickets: std::ops::Range<u32>) -> u32 {
    match ticket + 1 {
        next if next < tickets.end => next,
        _ => tickets.start,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_predicate::CmpOp;

    fn eval(op: ValueOp, left: Option<Num>, right: Option<Num>) -> Option<Num> {
        let apply = Apply {
            op,
            left: Operand::Computed(0),
            right: Operand::Computed(1),
        };
        let read = |operand| [left, right][usize::from(operand == Operand::Computed(1))];
        apply.eval(read).unwrap()
    }

    /// A group's DATE moves as a row's does, and fails past the last one.
    #[test]
    fn a_groups_date_moves_by_days() {
        const INFINITY: i128 = i32::MAX as i128;
        let moved = |day, days| {
            let (left, right) = (Operand::Computed(0), Operand::Int(days));
            let op = ValueOp::AddDays;
            Apply { op, left, right }.eval(|_| Some(Num::Int(day)))
        };
        assert_eq!(moved(10, -11).unwrap(), Some(Num::Int(-1)));
        assert_eq!(moved(INFINITY, -1).unwrap(), Some(Num::Int(INFINITY)));
        assert!(moved(INFINITY - 1, 1).is_err());
        assert_eq!(eval(ValueOp::AddDays, None, Some(Num::Int(1))), None);
    }

    /// As DuckDB computes them: NULL where a side is, but for AND, OR, NULLIF and COALESCE; `/`
    /// a float, an infinity or NaN by zero; integers exact, an error past `i128`; a float
    /// rounded half away from zero; NaN equal to itself and above every number, and -0 equal
    /// to 0, NULLIF's comparison too.
    #[test]
    fn a_value_computes_as_duckdb_does() {
        use Num::{Float, Int};
        let (yes, no, null) = (Some(Int(1)), Some(Int(0)), None);
        assert_eq!(eval(ValueOp::And, null, no), no);
        assert_eq!(eval(ValueOp::And, null, yes), null);
        assert_eq!(eval(ValueOp::Or, yes, null), yes);
        assert_eq!(eval(ValueOp::Or, no, null), null);
        assert_eq!(eval(ValueOp::Add, null, yes), null);
        assert_eq!(
            eval(ValueOp::Div, Some(Int(7)), Some(Int(2))),
            Some(Float(3.5))
        );
        let root = eval(ValueOp::RootDiv, Some(Int(9)), Some(Float(4.0)));
        assert_eq!(root, Some(Float(1.5)));
        let by_zero = |n| eval(ValueOp::Div, Some(Int(n)), Some(Int(0)));
        assert_eq!(by_zero(-1), Some(Float(f64::NEG_INFINITY)));
        assert!(matches!(by_zero(0), Some(Float(x)) if x.is_nan()));
        let max = Some(Int(i64::MAX.into()));
        let twice = Some(Int(2 * i128::from(i64::MAX)));
        assert_eq!(eval(ValueOp::Add, max, max), twice);
        assert_eq!(
            eval(ValueOp::Mul, max, Some(Float(0.5))),
            Some(Float(i64::MAX as f64 / 2.0))
        );
        let past = Apply {
            op: ValueOp::Mul,
            left: Operand::Computed(0),
            right: Operand::Int(2),
        };
        let overflow = past.eval(|_| Some(Int(i128::MAX)));
        assert_eq!(overflow, Err(wcol_aggregate::agg::AggError::Overflow));
        let whole = |a, b| eval(ValueOp::AddWhole, Some(Int(a)), Some(Float(b)));
        assert_eq!(
            [whole(100, 0.75), whole(-101, 0.25)],
            [Some(Int(100)), Some(Int(-100))]
        );
        let round = |x: f64, places| eval(ValueOp::Round, Some(Float(x)), Some(Int(places)));
        assert_eq!(round(2.5, 0), Some(Float(3.0)));
        assert_eq!(round(-2.5, 0), Some(Float(-3.0)));
        assert_eq!(round(1601.941292, 2), Some(Float(1601.94)));
        // Held a little below their ties, on them, and a little above; then before the point.
        for (x, places, rounded) in [
            (42.525, 2, 42.52),
            (-1.115, 2, -1.11),
            (0.285, 2, 0.28),
            (0.49999999999999994, 0, 0.0),
            (2608.625, 2, 2608.63),
            (-0.125, 2, -0.13),
            (1.255, 2, 1.25),
            (8.345, 2, 8.35),
            (-1123454262683412.1, 1, -1123454262683412.2),
            (1250.0, -2, 1300.0),
            (-1249.9, -2, -1200.0),
            (4.0, -1, 0.0),
            (-5.0, -400, 0.0),
            (f64::MAX, -20, f64::MAX),
            (f64::INFINITY, -2, f64::INFINITY),
        ] {
            assert_eq!(round(x, places), Some(Float(rounded)), "{x} to {places}");
        }
        // The rule needs each power of ten a double holds to be that power on every platform.
        for places in 0..=22 {
            let exact: f64 = format!("1e{places}").parse().unwrap();
            assert_eq!(10f64.powf(f64::from(places)), exact, "{places}");
        }
        assert_eq!(round(f64::MAX, 2), Some(Float(f64::MAX)));
        assert_eq!(eval(ValueOp::Round, max, Some(Int(2))), max);
        let compare =
            |op, a: f64, b: f64| eval(ValueOp::Compare(op), Some(Float(a)), Some(Float(b)));
        assert_eq!(compare(CmpOp::Eq, f64::NAN, f64::NAN), yes);
        assert_eq!(compare(CmpOp::Gt, f64::NAN, f64::INFINITY), yes);
        assert_eq!(compare(CmpOp::Eq, -0.0, 0.0), yes);
        assert_eq!(compare(CmpOp::Lt, 1.0, 0.5), no);
        assert_eq!(eval(ValueOp::NullIf, yes, yes), null);
        assert_eq!(eval(ValueOp::NullIf, yes, Some(Float(1.0))), null);
        assert_eq!(eval(ValueOp::NullIf, Some(Float(-0.0)), Some(Int(0))), null);
        assert_eq!(eval(ValueOp::NullIf, yes, no), yes);
        assert_eq!(eval(ValueOp::NullIf, yes, null), yes);
        assert_eq!(eval(ValueOp::NullIf, null, yes), null);
        assert_eq!(eval(ValueOp::Coalesce, null, yes), yes);
        assert_eq!(eval(ValueOp::Coalesce, no, yes), no);
        assert_eq!(eval(ValueOp::Coalesce, null, null), null);
        let big = Some(Int(i128::from(u64::MAX) + 1));
        assert_eq!(
            eval(
                ValueOp::Compare(CmpOp::Gt),
                big,
                Some(Int(i128::from(u64::MAX)))
            ),
            yes
        );
    }
}
