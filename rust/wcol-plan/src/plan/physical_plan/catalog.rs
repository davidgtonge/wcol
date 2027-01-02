//! Cached Parquet footer metadata the planner reads instead of files.

use std::borrow::Cow;
use std::num::NonZeroU64;
use std::sync::Arc;
use wcol_data::catalog::{PhysicalType, TimeUnit};
use wcol_data::date::add_days;
use wcol_exec::program::compute::{
    ArithOp, CastTo, ColumnExpr, Computed, DateField, Ticks, Type, Value,
};
use wcol_exec::program::lookup::FoundValues;
use wcol_parquet::footer::PageRanges;
use wcol_parquet::footer_plan::{Constants, SplitHint};

/// One column chunk from cached footer metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMeta {
    pub column: u32,
    pub row_group: u32,
    pub offset: u64,
    pub length: u64,
    pub rows: u64,
    /// Parquet compression codec of the column chunk (a decoder input).
    pub codec: i32,
    /// Its pages' bytes once decompressed ([`wcol_parquet::footer_plan::Chunk::uncompressed`]).
    pub uncompressed: Option<NonZeroU64>,
    /// The encodings its data pages may use ([`wcol_parquet::footer_plan::Chunk::encodings`]).
    pub encodings: Option<u64>,
    /// Its dictionary page's bytes on disk ([`wcol_parquet::footer_plan::Chunk::dictionary_bytes`]).
    pub dictionary_bytes: Option<u64>,
    /// Whether its page headers' ranges are believed ([`wcol_parquet::footer::Chunk::page_ranges`]).
    pub page_ranges: PageRanges,
    /// [`wcol_parquet::footer_plan::Chunk::int_range`].
    pub int_range: Option<(i64, i64)>,
}

impl ChunkMeta {
    /// As [`wcol_parquet::footer::Chunk::weight`].
    pub fn weight(&self) -> u64 {
        self.uncompressed.map_or(self.length, NonZeroU64::get)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetObject {
    pub object_id: String,
    /// Those its table has deleted among them.
    pub rows: u64,
    pub chunks: Vec<ChunkMeta>,
    /// [`wcol_parquet::Plan::deleted`].
    pub deleted: Vec<Arc<[u32]>>,
    /// [`wcol_parquet::Plan::constants`].
    pub constants: Constants,
}

impl ParquetObject {
    /// One of `chunks`, in a footer's order, whose table has deleted none of its rows.
    #[cfg(test)]
    pub(crate) fn of_chunks(object_id: impl Into<String>, chunks: Vec<ChunkMeta>) -> Self {
        let groups = chunks.chunk_by(|a, b| a.row_group == b.row_group);
        Self {
            object_id: object_id.into(),
            rows: groups.map(|group| group[0].rows).sum(),
            chunks,
            deleted: Vec::new(),
            constants: Constants::default(),
        }
    }

    /// The rows of `row_group` its table has deleted.
    pub fn deleted(&self, row_group: u32) -> Arc<[u32]> {
        let deleted = self.deleted.get(row_group as usize);
        deleted.cloned().unwrap_or_default()
    }
}

/// What the footers say of one column's values over a whole table. Each is `None` where they
/// do not say, or the planner should not trust what they say.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct LeafStats {
    /// Its Parquet physical type; `None` for a column between the leaves and a computed one.
    pub physical: Option<PhysicalType>,
    /// An upper bound on its distinct values.
    pub distinct_upper: Option<u64>,
    /// Its largest dictionary page, `None` when some chunk has none, and what a computed
    /// column's would take ([`ParquetMetadataCatalog::computed_dictionary_bytes`]). See
    /// [`few_valued_key`].
    pub dictionary_bytes: Option<u64>,
    /// Its least and greatest integer, as proof: no row's is outside them.
    pub int_range: Option<IntRange>,
    /// Where to split a range sort by it, if it is no integer: never proof of what its rows hold.
    pub split_hint: SplitHint,
}

impl LeafStats {
    /// A column of `physical` type whose files say nothing of its values.
    pub fn of(physical: PhysicalType) -> Self {
        Self {
            physical: Some(physical),
            ..Self::default()
        }
    }
}

/// What planning reads of one table's files, or of a join's two.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct ParquetMetadataCatalog {
    /// Its Parquet objects, in job-source order: a CSV file, a table in memory and a join's
    /// rows have none.
    pub objects: Vec<ParquetObject>,
    /// Each column's statistics, parallel to the footer's leaves, then the row id's and the
    /// computed columns' ([`Self::with_computed`]). Empty means unknown: a hash exchange is
    /// not chosen, because a text group key must not be routed by guess.
    pub leaves: Vec<LeafStats>,
    /// The column after the leaves, which a scan may fill with row ids ([`row_id_column`]).
    /// Computed columns follow it ([`Self::with_computed`]).
    pub row_id: Option<u32>,
}

/// The smaller of two bounds, either of which may be unknown.
fn min_known(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (known, None) | (None, known) => known,
    }
}

/// An integer column's least and greatest values.
pub(crate) type IntRange = (i64, i64);

/// The integers a scan computes a value in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntWidth {
    Int32,
    Int64,
}

impl IntWidth {
    fn holds(self, value: i64) -> bool {
        match self {
            Self::Int32 => i32::try_from(value).is_ok(),
            Self::Int64 => true,
        }
    }
}

/// The range that holds each of `ranges`: none when any is unknown, or there is none.
fn hull(mut ranges: impl Iterator<Item = Option<IntRange>>) -> Option<IntRange> {
    let hull = ranges.try_fold(None, |had: Option<IntRange>, range| {
        let (low, high) = range?;
        Some(Some(had.map_or((low, high), |(min, max)| {
            (min.min(low), max.max(high))
        })))
    });
    hull.flatten()
}

/// The range of `left op right` computed in `width`: each operand at its bounds gives the
/// result's. None where a bound would overflow, which the scan checks each row for, and none
/// of a quotient or a remainder.
fn arith_range(op: ArithOp, left: IntRange, right: IntRange, width: IntWidth) -> Option<IntRange> {
    let apply = |(x, y): (i64, i64)| match op {
        ArithOp::Add => x.checked_add(y),
        ArithOp::Sub => x.checked_sub(y),
        ArithOp::Mul => x.checked_mul(y),
        ArithOp::Div | ArithOp::Rem | ArithOp::Pow => None,
    };
    let ((a, b), (c, d)) = (left, right);
    let corners = [(a, c), (a, d), (b, c), (b, d)].map(apply);
    corners
        .into_iter()
        .try_fold((i64::MAX, i64::MIN), |(min, max), corner| {
            let corner = corner.filter(|&corner| width.holds(corner))?;
            Some((min.min(corner), max.max(corner)))
        })
}

/// The distinct bound and range of a cast to `to` of a column with these.
fn cast_statistics(
    to: CastTo,
    distinct: Option<u64>,
    range: Option<IntRange>,
) -> (Option<u64>, Option<IntRange>) {
    match to {
        CastTo::Int32 | CastTo::TryInt32 => {
            let fits =
                |&(min, max): &IntRange| IntWidth::Int32.holds(min) && IntWidth::Int32.holds(max);
            (distinct, range.filter(fits))
        }
        CastTo::Int64 | CastTo::TryInt64 => (distinct, range),
        CastTo::Float | CastTo::TryFloat => (distinct, None),
        // Those it keeps are the column's own.
        CastTo::Digits(_) | CastTo::TryDigits(_) => (distinct, range),
        CastTo::Shortened(_) => (distinct, None),
    }
}

/// The distinct bound and range of the day each of a column's times, counting `unit`, is in.
fn day_statistics(
    unit: TimeUnit,
    distinct: Option<u64>,
    range: Option<IntRange>,
) -> (Option<u64>, Option<IntRange>) {
    let ticks = Ticks::Of(unit);
    let day = |value: i64| match ticks.is_infinite(value) {
        true => value.signum() * Ticks::Days.infinity(),
        false => value.div_euclid(ticks.per_day()),
    };
    let range = range.map(|(min, max)| (day(min), day(max)));
    let days = range.and_then(|(min, max)| u64::try_from(max - min + 1).ok());
    (min_known(distinct, days), range)
}

/// The distinct bound and range of the minute each of a column's seconds is in.
fn trunc_minute_statistics(
    distinct: Option<u64>,
    seconds: Option<IntRange>,
) -> (Option<u64>, Option<IntRange>) {
    let floor = |value: i64| value.div_euclid(60).checked_mul(60);
    let range = seconds.and_then(|(min, max)| Some((floor(min)?, floor(max)?)));
    let minutes = range
        .and_then(|(min, max)| max.checked_sub(min))
        .and_then(|span| u64::try_from(span / 60 + 1).ok());
    (min_known(distinct, minutes), range)
}

/// The least and greatest values a date's `field` may have: none of one that counts on.
fn date_part_range(field: DateField) -> Option<IntRange> {
    match field {
        DateField::Year | DateField::MonthNumber | DateField::QuarterNumber => None,
        DateField::Month => Some((1, 12)),
        DateField::Day => Some((1, 31)),
        DateField::Week => Some((1, 53)),
        DateField::Quarter => Some((1, 4)),
        DateField::DayOfWeek => Some((0, 6)),
        DateField::IsoDayOfWeek => Some((1, 7)),
        DateField::DayOfYear => Some((1, 366)),
        DateField::Hour => Some((0, 23)),
        DateField::Minute | DateField::Second => Some((0, 59)),
        DateField::Millisecond => Some((0, 59_999)),
    }
}

/// Whether column `id`, which counts `ticks`, may hold an infinite date or time: one of `computed`
/// may if what it is made of may, and a file's unless its `range` rules them out.
pub(crate) fn may_be_infinite(
    id: u32,
    ticks: Ticks,
    computed: &[Computed],
    range: &impl Fn(u32) -> Option<IntRange>,
) -> bool {
    match computed.iter().find(|column| column.id == id) {
        None => {
            range(id).is_none_or(|(min, max)| min <= -ticks.infinity() || max >= ticks.infinity())
        }
        Some(column) => match column.expr {
            ColumnExpr::Constant(Value::Int(value)) => ticks.is_infinite(value),
            ColumnExpr::DateTrunc { column, ticks, .. }
            | ColumnExpr::AddInterval { column, ticks, .. } => {
                may_be_infinite(column, ticks, computed, range)
            }
            ColumnExpr::AddDays { column, .. } => may_be_infinite(column, ticks, computed, range),
            ColumnExpr::Day { column, unit } => {
                may_be_infinite(column, Ticks::Of(unit), computed, range)
            }
            _ => true,
        },
    }
}

/// The column a scan fills with each row's id: the one after the last of a table's `leaves`.
/// `None` when the leaves are unknown.
pub(crate) fn row_id_column(leaves: usize) -> Option<u32> {
    (leaves > 0).then_some(leaves as u32)
}

impl ParquetMetadataCatalog {
    /// These statistics and `computed`'s, each bounded from its input's as its expression
    /// maps them, so the planner sizes a computed column as any other.
    /// Without any, these are lent as they are: a catalog holds every chunk of its table, and
    /// a copy for each query planned over it was most of what planning a small one took.
    pub fn with_computed(&self, computed: &[Computed]) -> Cow<'_, Self> {
        if computed.is_empty() {
            return Cow::Borrowed(self);
        }
        let mut out = self.clone();
        for column in computed {
            let (physical, distinct, range) = out.computed_statistics(&column.expr, computed);
            let at = column.id as usize;
            let dictionary = out.computed_dictionary_bytes(&column.expr);
            out.leaves.resize(at + 1, LeafStats::default());
            let leaf = &mut out.leaves[at];
            leaf.physical = Some(physical);
            leaf.distinct_upper = distinct;
            leaf.int_range = range;
            leaf.dictionary_bytes = dictionary;
        }
        Cow::Owned(out)
    }

    /// About what a dictionary of a computed column's values takes: those of the columns it takes
    /// its values from together, where all have one. Next to nothing for the lengths of texts,
    /// which are few however many the texts.
    fn computed_dictionary_bytes(&self, expr: &ColumnExpr) -> Option<u64> {
        match expr {
            ColumnExpr::RowId => None,
            ColumnExpr::ByteLength { .. }
            | ColumnExpr::CharLength { .. }
            | ColumnExpr::Constant(_) => Some(0),
            ColumnExpr::Case {
                branches,
                otherwise,
                ..
            } => self.dictionaries_of(branches.iter().map(|branch| branch.then).chain(*otherwise)),
            ColumnExpr::Place { .. } => None,
            ColumnExpr::Found { of, column, .. } => match &of.column(*column)?.values {
                FoundValues::Words { words, .. } => Some(words.byte_len() as u64),
                _ => None,
            },
            _ => self.dictionaries_of(expr.inputs()),
        }
    }

    /// The bytes of `columns`' dictionaries together, where each has one.
    fn dictionaries_of(&self, mut columns: impl Iterator<Item = u32>) -> Option<u64> {
        let bytes = |id: u32| self.leaf(id)?.dictionary_bytes;
        columns.try_fold(0, |sum: u64, id| Some(sum.saturating_add(bytes(id)?)))
    }

    /// A computed column's physical type (a looked-up one's own, BYTE_ARRAY for text, DOUBLE for
    /// floats, else INT64), its distinct bound and its range, from its inputs' among `computed`.
    /// Arithmetic that may overflow has no range: the scan checks each row. A mapped text column has
    /// at most its input's values, and a `CASE` its values' together.
    fn computed_statistics(
        &self,
        expr: &ColumnExpr,
        computed: &[Computed],
    ) -> (PhysicalType, Option<u64>, Option<IntRange>) {
        let distinct = |id: u32| self.leaf(id)?.distinct_upper;
        let range = |id: u32| self.leaf(id)?.int_range;
        let (distinct, range) = match *expr {
            ColumnExpr::Case {
                ref branches,
                otherwise,
                ..
            } => {
                let values = branches.iter().map(|branch| branch.then).chain(otherwise);
                let distinct = (values.clone().map(distinct))
                    .try_fold(0u64, |sum, n| Some(sum.saturating_add(n?)));
                let range = hull(values.map(range));
                (distinct, range.filter(|_| expr.ty() == Type::Int))
            }
            ColumnExpr::RowId => (None, None),
            ColumnExpr::Constant(Value::Int(value)) => (Some(1), Some((value, value))),
            ColumnExpr::Constant(Value::Float(_) | Value::Text(_)) => (Some(1), None),
            ColumnExpr::Arith {
                op,
                left,
                right,
                of,
            } => {
                let range = (range(left).zip(range(right)))
                    .filter(|_| of == Type::Int)
                    .and_then(|(l, r)| {
                        arith_range(op, l, r, self.arith_width(left, right, computed))
                    });
                let distinct = distinct(left).zip(distinct(right));
                (distinct.and_then(|(l, r)| l.checked_mul(r)), range)
            }
            ColumnExpr::Cast { column: id, to } => cast_statistics(to, distinct(id), range(id)),
            ColumnExpr::Day { column: id, unit } => day_statistics(unit, distinct(id), range(id)),
            ColumnExpr::Math { column: id, .. } | ColumnExpr::Round { column: id, .. } => {
                (distinct(id), None)
            }
            ColumnExpr::Compare { .. } | ColumnExpr::Like { .. } => (Some(2), Some((0, 1))),
            ColumnExpr::DateTrunc {
                column: seconds,
                field: DateField::Minute,
                ticks: Ticks::Of(TimeUnit::Seconds),
            } => trunc_minute_statistics(distinct(seconds), range(seconds)),
            ColumnExpr::MinuteOfHour { seconds } => {
                (min_known(distinct(seconds), Some(60)), Some((0, 59)))
            }
            ColumnExpr::DatePart {
                column: id, field, ..
            } => {
                let range = date_part_range(field);
                let values = range.map(|(min, max)| (max - min + 1) as u64);
                (min_known(distinct(id), values), range)
            }
            ColumnExpr::DateTrunc { column: id, .. }
            | ColumnExpr::AddInterval { column: id, .. }
            | ColumnExpr::Strftime { column: id, .. }
            | ColumnExpr::Printed { column: id, .. } => (distinct(id), None),
            ColumnExpr::DateSub {
                from,
                to,
                field,
                ticks,
            } => {
                let pairs = distinct(from).zip(distinct(to));
                let days = (range(to).zip(range(from)))
                    .filter(|_| field == DateField::Day && ticks == [Ticks::Days; 2])
                    .and_then(|(to, from)| arith_range(ArithOp::Sub, to, from, IntWidth::Int64));
                (pairs.and_then(|(from, to)| from.checked_mul(to)), days)
            }
            ColumnExpr::AddDays { column: id, days } => {
                let pairs = distinct(id).zip(distinct(days));
                let range = (range(id).zip(range(days))).and_then(|((min, max), (less, more))| {
                    Some((add_days(min, less)?, add_days(max, more)?))
                });
                (pairs.and_then(|(day, days)| day.checked_mul(days)), range)
            }
            ColumnExpr::ByteLength { text }
            | ColumnExpr::CharLength { text }
            | ColumnExpr::Fingerprint { text } => (distinct(text), None),
            // Both halves are of one text: as a key beside its low half, the high one adds no
            // groups to the bound of the two, their product.
            ColumnExpr::FingerprintHigh { .. } => (Some(1), None),
            ColumnExpr::MapText { text, .. } => (distinct(text), None),
            ColumnExpr::Place { ref of, .. } => {
                let rows = of.rows();
                (Some(rows as u64), Some((0, rows.max(1) as i64 - 1)))
            }
            ColumnExpr::Found { ref of, column, .. } => {
                let found = of.column(column);
                let range = found.and_then(|found| found.range());
                let values = match found.map(|found| &found.values) {
                    Some(FoundValues::Words { words, .. }) => Some(words.as_entries().len() as u64),
                    _ => range.map(|(least, most)| most.abs_diff(least).saturating_add(1)),
                };
                (min_known(Some(of.rows() as u64), values), range)
            }
            ColumnExpr::Concat { ref parts } => {
                let product = |product: u64, &part| product.checked_mul(distinct(part)?);
                (parts.iter().try_fold(1, product), None)
            }
        };
        let found = match expr {
            ColumnExpr::Found { of, column, .. } => of.column(*column),
            _ => None,
        };
        let physical = match (found, expr.ty()) {
            (Some(found), _) => found.typed.physical,
            (None, Type::Text) => PhysicalType::ByteArray,
            (None, Type::Int) => PhysicalType::Int64,
            (None, Type::Float) => PhysicalType::Double,
        };
        (physical, distinct, range)
    }

    /// Column `id`'s statistics, if it is among the columns known.
    pub fn leaf(&self, id: u32) -> Option<&LeafStats> {
        self.leaves.get(id as usize)
    }

    /// Column `id`'s physical type, where known.
    pub fn physical(&self, id: u32) -> Option<PhysicalType> {
        self.leaf(id)?.physical
    }

    /// The integers the scan computes `left` and `right`'s arithmetic in: INT32 when both
    /// operands are, a constant among `computed` when it fits, else INT64.
    fn arith_width(&self, left: u32, right: u32, computed: &[Computed]) -> IntWidth {
        let narrow = |id: u32| match computed.iter().find(|c| c.id == id) {
            Some(Computed {
                expr: ColumnExpr::Constant(Value::Int(value)),
                ..
            }) => i32::try_from(*value).is_ok(),
            _ => self.physical(id) == Some(PhysicalType::Int32),
        };
        match narrow(left) && narrow(right) {
            true => IntWidth::Int32,
            false => IntWidth::Int64,
        }
    }

    /// A table of `leaves` whose files say nothing of their values.
    #[cfg(any(feature = "csv", feature = "native", feature = "vortex"))]
    pub(crate) fn without_statistics(leaves: &[wcol_parquet::footer_plan::Leaf]) -> Self {
        Self {
            leaves: (leaves.iter().map(|leaf| LeafStats::of(leaf.physical))).collect(),
            row_id: row_id_column(leaves.len()),
            ..Self::default()
        }
    }

    /// One table backed by `objects` (same schema), in job-source order. Column statistics
    /// cover every object's chunks, so a table split into parts plans like the whole file.
    pub(crate) fn from_footers(objects: &[(&str, &wcol_parquet::Plan)]) -> Self {
        use wcol_parquet::footer_plan::Chunk;
        use wcol_parquet::{
            leaf_dictionary_bytes, leaf_distinct_upper, leaf_int_ranges, leaf_split_hints,
        };
        let leaves = objects
            .first()
            .map_or(&[][..], |(_, footer)| footer.leaves.as_slice());
        let chunks: Vec<&Chunk> = objects
            .iter()
            .flat_map(|(_, footer)| &footer.chunks)
            .collect();
        let plans: Vec<&wcol_parquet::Plan> = objects.iter().map(|(_, footer)| *footer).collect();
        let int_ranges = leaf_int_ranges(leaves.len(), &plans);
        let mut split_hints = leaf_split_hints(leaves.len(), &plans);
        let distinct_upper = leaf_distinct_upper(leaves, &chunks);
        let dictionary_bytes = leaf_dictionary_bytes(leaves, &chunks);
        // Each of these is as long as `leaves`. By index, which a plan of a hundred columns
        // builds in a fifth of the instructions a zip of the vectors took.
        let stats = (leaves.iter().enumerate())
            .map(|(at, leaf)| LeafStats {
                physical: Some(leaf.physical),
                distinct_upper: distinct_upper[at],
                dictionary_bytes: dictionary_bytes[at],
                int_range: int_ranges[at],
                split_hint: std::mem::take(&mut split_hints[at]),
            })
            .collect();
        Self {
            objects: objects
                .iter()
                .map(|(object_id, footer)| ParquetObject {
                    object_id: object_id.to_string(),
                    rows: footer.rows,
                    chunks: footer
                        .chunks
                        .iter()
                        .map(|chunk| ChunkMeta {
                            column: chunk.leaf,
                            row_group: chunk.row_group,
                            offset: chunk.pages.start,
                            length: chunk.pages.len,
                            rows: footer.row_groups[chunk.row_group as usize],
                            codec: chunk.pages.codec,
                            uncompressed: chunk.pages.uncompressed,
                            encodings: chunk.pages.encodings,
                            dictionary_bytes: chunk.pages.dictionary,
                            page_ranges: chunk.pages.page_ranges,
                            int_range: chunk.int_range,
                        })
                        .collect(),
                    deleted: footer.deleted.clone(),
                    constants: Arc::clone(&footer.constants),
                })
                .collect(),
            leaves: stats,
            row_id: row_id_column(leaves.len()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A computed column's range is its input's mapped, or none where that overflows: the
    /// scan then checks each row.
    #[test]
    fn a_computed_range_is_none_where_it_would_overflow() {
        let catalog = ParquetMetadataCatalog {
            leaves: vec![
                LeafStats {
                    int_range: Some((0, i64::from(i32::MAX))),
                    ..LeafStats::of(PhysicalType::Int32)
                },
                LeafStats {
                    int_range: Some((i64::MIN, 119)),
                    ..LeafStats::of(PhysicalType::Int64)
                },
            ],
            ..ParquetMetadataCatalog::default()
        };
        let constant = |id, value| Computed {
            id,
            expr: ColumnExpr::Constant(Value::Int(value)),
        };
        let wide = 3_000_000_000;
        let computed = [constant(2, -1), constant(3, 1), constant(4, wide)];
        let catalog = catalog.with_computed(&computed);
        let range = |expr| catalog.computed_statistics(&expr, &computed).2;
        let arith = |op, left, right| ColumnExpr::Arith {
            op,
            left,
            right,
            of: Type::Int,
        };
        let int32_max = i64::from(i32::MAX);
        assert_eq!(range(arith(ArithOp::Add, 0, 2)), Some((-1, int32_max - 1)));
        assert_eq!(range(arith(ArithOp::Sub, 3, 0)), Some((1 - int32_max, 1)));
        assert_eq!(range(arith(ArithOp::Add, 3, 0)), None, "past INT32");
        let widened = Some((wide, int32_max + wide));
        assert_eq!(range(arith(ArithOp::Add, 0, 4)), widened, "added in INT64");
        assert_eq!(range(arith(ArithOp::Mul, 0, 2)), Some((-int32_max, 0)));
        assert_eq!(range(arith(ArithOp::Mul, 1, 1)), None, "past INT64");
        assert_eq!(range(arith(ArithOp::Rem, 0, 3)), None);
        let minute = ColumnExpr::DateTrunc {
            column: 1,
            field: DateField::Minute,
            ticks: Ticks::Of(TimeUnit::Seconds),
        };
        assert_eq!(range(minute), None);
    }

    /// A file's range rules an infinite date out, for what is cut or moved of it too.
    #[test]
    fn a_range_rules_an_infinite_date_out() {
        let micros = Ticks::Of(TimeUnit::Micros);
        let start = |column, ticks| ColumnExpr::DateTrunc {
            column,
            field: DateField::Hour,
            ticks,
        };
        let day_of = |column| ColumnExpr::Day {
            column,
            unit: TimeUnit::Micros,
        };
        let computed = [
            (10, start(0, Ticks::Days)),
            (11, start(3, micros)),
            (12, ColumnExpr::Constant(Value::Int(i64::MAX))),
            (13, day_of(4)),
            (14, day_of(3)),
        ]
        .map(|(id, expr)| Computed { id, expr });
        let last = i64::from(i32::MAX);
        let ranges = [
            Some((-5, last - 1)),
            Some((-5, last)),
            Some((-last, 5)),
            None,
            Some((0, last)),
        ];
        let infinite =
            |id, ticks| may_be_infinite(id, ticks, &computed, &|id: u32| ranges[id as usize]);
        for (id, expected) in [
            (0, false),
            (1, true),
            (2, true),
            (3, true),
            (13, false),
            (14, true),
        ] {
            assert_eq!(infinite(id, Ticks::Days), expected, "{id}");
        }
        for (id, expected) in [(4, false), (3, true), (10, false), (11, true), (12, true)] {
            assert_eq!(infinite(id, micros), expected, "{id}");
        }
    }

    #[test]
    fn arithmetic_bounds_come_from_its_operands_at_theirs() {
        let range = |op, width| arith_range(op, (-2, 3), (4, 5), width);
        assert_eq!(range(ArithOp::Add, IntWidth::Int32), Some((2, 8)));
        assert_eq!(range(ArithOp::Sub, IntWidth::Int32), Some((-7, -1)));
        assert_eq!(range(ArithOp::Mul, IntWidth::Int32), Some((-10, 15)));
        assert_eq!(range(ArithOp::Div, IntWidth::Int64), None);
        let int32_max = i64::from(i32::MAX);
        let add = |width| arith_range(ArithOp::Add, (0, int32_max), (1, 1), width);
        assert_eq!(add(IntWidth::Int32), None, "past INT32");
        assert_eq!(add(IntWidth::Int64), Some((1, int32_max + 1)));
    }

    #[test]
    fn a_hull_holds_every_range_and_is_unknown_when_one_is() {
        assert_eq!(
            hull([Some((3, 4)), Some((-1, 2))].into_iter()),
            Some((-1, 4))
        );
        assert_eq!(hull([Some((3, 4)), None].into_iter()), None);
        assert_eq!(hull(std::iter::empty()), None);
    }

    #[test]
    fn a_cast_keeps_the_range_its_type_holds() {
        let wide = Some((0, i64::from(i32::MAX) + 1));
        assert_eq!(
            cast_statistics(CastTo::Int32, Some(9), wide),
            (Some(9), None)
        );
        assert_eq!(
            cast_statistics(CastTo::Int64, Some(9), wide),
            (Some(9), wide)
        );
        let narrow = Some((-5, 5));
        assert_eq!(cast_statistics(CastTo::Int32, None, narrow), (None, narrow));
        assert_eq!(
            cast_statistics(CastTo::Float, Some(9), narrow),
            (Some(9), None)
        );
    }

    #[test]
    fn a_minute_has_its_seconds_bounds_floored_and_no_more_values_than_minutes() {
        let seconds = Some((-1, 125));
        let stats = trunc_minute_statistics(Some(1000), seconds);
        assert_eq!(stats, (Some(4), Some((-60, 120))));
        assert_eq!(trunc_minute_statistics(Some(2), seconds).0, Some(2));
        assert_eq!(trunc_minute_statistics(Some(7), None), (Some(7), None));
    }
}
