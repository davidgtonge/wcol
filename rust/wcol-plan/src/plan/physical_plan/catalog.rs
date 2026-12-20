//! Cached Parquet footer metadata the planner reads instead of files.

use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{ColumnExpr, Computed, Type, Value};
use wcol_parquet::physical_type;

/// One column chunk from cached footer metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMeta {
    pub column: u32,
    pub row_group: u32,
    pub offset: u64,
    pub length: u64,
    pub rows: u64,
    /// The data span already contains the dictionary page.
    pub dictionary_in_span: bool,
    /// Parquet compression codec of the column chunk (a decoder input).
    pub codec: i32,
    /// Its pages' bytes once decompressed, headers included.
    pub uncompressed: u64,
    /// The encodings its data pages may use ([`wcol_parquet::footer_plan::Chunk::encodings`]).
    pub encodings: Option<u64>,
    /// Its dictionary page's bytes on disk ([`wcol_parquet::footer_plan::Chunk::dictionary_bytes`]).
    pub dictionary_bytes: Option<u64>,
    /// Footer integer `(min, max)` of the chunk's non-null values (see [`int_range`]).
    pub int_range: Option<(i64, i64)>,
}

/// A chunk's integer bounds, read as signed, as the scanner widens INT32 and INT64: `None`
/// when the footer lacks one, or gives a max below the min.
pub(crate) fn int_range(min: Option<i64>, max: Option<i64>) -> Option<(i64, i64)> {
    match (min, max) {
        (Some(min), Some(max)) if min <= max => Some((min, max)),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetObject {
    pub object_id: String,
    pub chunks: Vec<ChunkMeta>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMeta {
    pub table: String,
    pub objects: Vec<ParquetObject>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ParquetMetadataCatalog {
    pub tables: Vec<TableMeta>,
    /// Parquet physical type per leaf, parallel to the footer. Empty means unknown:
    /// a hash exchange is not chosen, because a text group key must not be routed by guess.
    pub leaf_physical: Vec<i32>,
    /// Per-leaf distinct-count upper bound from footer statistics. Missing slots
    /// or `None` mean that leaf has no bound the planner should trust.
    pub leaf_distinct_upper: Vec<Option<u64>>,
    /// Largest dictionary page per leaf, `None` when some chunk has none. See
    /// [`few_valued_key`].
    pub leaf_dictionary_bytes: Vec<Option<u64>>,
    /// Footer chunk statistics: integer min per leaf when available.
    pub leaf_min_i64: Vec<Option<i64>>,
    /// Footer chunk statistics: integer max per leaf when available.
    pub leaf_max_i64: Vec<Option<i64>>,
    /// Footer chunk statistics: lexicographic min per leaf when available.
    pub leaf_min_bytes: Vec<Option<Vec<u8>>>,
    /// Footer chunk statistics: lexicographic max per leaf when available.
    pub leaf_max_bytes: Vec<Option<Vec<u8>>>,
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

/// The column a scan fills with each row's id: the one after the last of a table's `leaves`.
/// `None` when the leaves are unknown.
pub fn row_id_column(leaves: usize) -> Option<u32> {
    (leaves > 0).then_some(leaves as u32)
}

impl ParquetMetadataCatalog {
    pub fn row_id_column(&self) -> Option<u32> {
        self.row_id
    }

    /// These statistics and `computed`'s, each bounded from its input's as its expression
    /// maps them, so the planner sizes a computed column as any other.
    pub fn with_computed(&self, computed: &[Computed]) -> Self {
        let mut out = self.clone();
        for column in computed {
            let (physical, distinct, range) = out.computed_statistics(&column.expr);
            let at = column.id as usize;
            let set = |at: usize| at + 1;
            out.leaf_physical.resize(set(at), -1);
            out.leaf_physical[at] = physical;
            out.leaf_distinct_upper.resize(set(at), None);
            out.leaf_distinct_upper[at] = distinct;
            out.leaf_min_i64.resize(set(at), None);
            out.leaf_min_i64[at] = range.map(|(min, _)| min);
            out.leaf_max_i64.resize(set(at), None);
            out.leaf_max_i64[at] = range.map(|(_, max)| max);
        }
        out
    }

    /// A computed column's physical type (BYTE_ARRAY for text, else INT64), its distinct
    /// bound and its range, from its input's. A sum that may overflow has no range: the scan
    /// checks each row. A mapped text column has at most its input's values, and a `CASE` its
    /// values' together.
    fn computed_statistics(&self, expr: &ColumnExpr) -> (i32, Option<u64>, Option<(i64, i64)>) {
        let column = |id: u32| {
            let at = id as usize;
            let distinct = self.leaf_distinct_upper.get(at).copied().flatten();
            let min = self.leaf_min_i64.get(at).copied().flatten();
            let max = self.leaf_max_i64.get(at).copied().flatten();
            let physical = self.leaf_physical.get(at).copied();
            (physical, distinct, min.zip(max))
        };
        let (distinct, range) = match *expr {
            ColumnExpr::Case {
                ref branches,
                otherwise,
                ..
            } => {
                let values = branches.iter().map(|branch| branch.then).chain(otherwise);
                let stats = || values.clone().map(column);
                let distinct =
                    stats().try_fold(0u64, |sum, (_, n, _)| Some(sum.saturating_add(n?)));
                let range = stats().try_fold(None, |had: Option<(i64, i64)>, (_, _, range)| {
                    let (low, high) = range?;
                    Some(Some(had.map_or((low, high), |(min, max)| {
                        (min.min(low), max.max(high))
                    })))
                });
                (distinct, range.flatten().filter(|_| expr.ty() == Type::Int))
            }
            ColumnExpr::RowId => (None, None),
            ColumnExpr::Constant(Value::Int(value)) => (Some(1), Some((value, value))),
            ColumnExpr::Constant(Value::Text(_)) => (Some(1), None),
            ColumnExpr::AddInt { column: id, delta } => {
                let (physical, distinct, range) = column(id);
                // As the scan adds: in INT32 when the integer fits it, else in INT64.
                let width = match physical {
                    Some(physical_type::INT32) if i32::try_from(delta).is_ok() => {
                        i64::from(i32::MIN)..=i64::from(i32::MAX)
                    }
                    _ => i64::MIN..=i64::MAX,
                };
                let add = |value: i64| value.checked_add(delta).filter(|sum| width.contains(sum));
                let range = range.and_then(|(min, max)| Some((add(min)?, add(max)?)));
                (distinct, range)
            }
            ColumnExpr::TruncMinute { seconds } => {
                let (_, distinct, range) = column(seconds);
                let floor = |value: i64| value.div_euclid(60).checked_mul(60);
                let range = range.and_then(|(min, max)| Some((floor(min)?, floor(max)?)));
                let minutes = range
                    .and_then(|(min, max)| max.checked_sub(min))
                    .and_then(|span| u64::try_from(span / 60 + 1).ok());
                (min_known(distinct, minutes), range)
            }
            ColumnExpr::MinuteOfHour { seconds } => {
                (min_known(column(seconds).1, Some(60)), Some((0, 59)))
            }
            ColumnExpr::ByteLength { text } | ColumnExpr::CharLength { text } => {
                (column(text).1, None)
            }
            ColumnExpr::MapText { text, .. } => (column(text).1, None),
        };
        let physical = match expr.kind() {
            ColumnKind::Text => physical_type::BYTE_ARRAY,
            ColumnKind::Number => physical_type::INT64,
        };
        (physical, distinct, range)
    }

    /// One table backed by `objects` (same schema), in job-source order. Column statistics
    /// cover every object's chunks, so a table split into parts plans like the whole file.
    pub fn from_footers(table: &str, objects: &[(&str, &wcol_parquet::Plan)]) -> Self {
        use wcol_parquet::footer_plan::Chunk;
        use wcol_parquet::{
            leaf_byte_bounds, leaf_dictionary_bytes, leaf_distinct_upper, leaf_int_bounds,
        };
        let leaves = objects
            .first()
            .map_or(&[][..], |(_, footer)| footer.leaves.as_slice());
        let chunks: Vec<&Chunk> = objects
            .iter()
            .flat_map(|(_, footer)| &footer.chunks)
            .collect();
        let (leaf_min_i64, leaf_max_i64) = leaf_int_bounds(leaves, &chunks);
        let plans: Vec<&wcol_parquet::Plan> = objects.iter().map(|(_, footer)| *footer).collect();
        let (leaf_min_bytes, leaf_max_bytes) = leaf_byte_bounds(leaves.len(), &plans);
        Self {
            tables: vec![TableMeta {
                table: table.to_string(),
                objects: objects
                    .iter()
                    .map(|(object_id, footer)| ParquetObject {
                        object_id: object_id.to_string(),
                        chunks: footer
                            .chunks
                            .iter()
                            .map(|chunk| ChunkMeta {
                                column: chunk.leaf,
                                row_group: chunk.row_group,
                                offset: chunk.pages.start,
                                length: chunk.pages.len,
                                rows: footer.row_groups[chunk.row_group as usize],
                                dictionary_in_span: chunk.pages.dictionary.is_some(),
                                codec: chunk.pages.codec,
                                uncompressed: chunk.pages.uncompressed,
                                encodings: chunk.pages.encodings,
                                dictionary_bytes: chunk.pages.dictionary,
                                int_range: int_range(chunk.min_i64, chunk.max_i64),
                            })
                            .collect(),
                    })
                    .collect(),
            }],
            leaf_physical: leaves.iter().map(|leaf| leaf.physical).collect(),
            leaf_distinct_upper: leaf_distinct_upper(leaves, &chunks),
            leaf_dictionary_bytes: leaf_dictionary_bytes(leaves, &chunks),
            leaf_min_i64,
            leaf_max_i64,
            leaf_min_bytes,
            leaf_max_bytes,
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
            leaf_physical: vec![physical_type::INT32, physical_type::INT64],
            leaf_min_i64: vec![Some(0), Some(i64::MIN)],
            leaf_max_i64: vec![Some(i64::from(i32::MAX)), Some(119)],
            ..ParquetMetadataCatalog::default()
        };
        let range = |expr| catalog.computed_statistics(&expr).2;
        let add = |delta| ColumnExpr::AddInt { column: 0, delta };
        assert_eq!(range(add(-1)), Some((-1, i64::from(i32::MAX) - 1)));
        assert_eq!(range(add(1)), None, "past INT32");
        let wide = 3_000_000_000;
        let widened = Some((wide, i64::from(i32::MAX) + wide));
        assert_eq!(range(add(wide)), widened, "added in INT64");
        assert_eq!(range(ColumnExpr::TruncMinute { seconds: 1 }), None);
    }
}
