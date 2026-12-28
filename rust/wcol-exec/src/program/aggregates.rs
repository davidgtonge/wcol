//! What the tasks and the planner check of a program's aggregates, their kinds in partials, and how
//! a text value becomes a `COUNT(DISTINCT)` key.

use crate::program::types::{AggExpr, AggKind};
use wcol_aggregate::schema;
use wcol_data::catalog::{CatalogColumn, ColumnKind};

/// The column of the plan's `COUNT(DISTINCT ..)` aggregates. All of them must share one
/// column: it becomes a hidden last group key.
pub fn distinct_column(aggregates: &[AggExpr]) -> Result<Option<u32>, String> {
    let mut columns = aggregates.iter().filter_map(|agg| agg.distinct());
    let first = columns.next();
    if columns.any(|column| Some(column) != first) {
        return Err("COUNT(DISTINCT) on more than one column is not supported".to_string());
    }
    Ok(first)
}

/// Whether a scan keys `distinct`, the column its `COUNT(DISTINCT)`s count, by 64-bit hashes of
/// its values rather than the strings: a text column with no GROUP BY and nothing but
/// `COUNT(DISTINCT)`s. Only how many values there are is needed, and the value is folded away.
/// A reducer of those partials must type the value as an integer.
pub fn hashes_text_distinct(
    group_by: &[u32],
    aggregates: &[AggExpr],
    distinct: Option<u32>,
    catalog: &[CatalogColumn],
) -> bool {
    group_by.is_empty()
        && aggregates.iter().all(|agg| agg.distinct().is_some())
        && distinct
            .and_then(|column| catalog.get(column as usize))
            .is_some_and(|column| column.kind() == ColumnKind::Text)
}

/// What a job's partials name `agg`: `COUNT(*)` too, which is no [`AggKind`], as it is of no
/// column.
pub fn partial_kind(agg: AggExpr) -> schema::AggKind {
    use schema::AggKind as Partial;
    let AggExpr::Of { kind, .. } = agg else {
        return Partial::CountStar;
    };
    match kind {
        AggKind::Count => Partial::Count,
        AggKind::Sum => Partial::Sum,
        AggKind::Avg => Partial::Avg,
        AggKind::Min => Partial::Min,
        AggKind::Max => Partial::Max,
        AggKind::ApproxDistinct => Partial::ApproxDistinct,
        AggKind::CountDistinct => Partial::CountDistinct,
        AggKind::VarPop => Partial::VarPop,
        AggKind::VarSamp => Partial::VarSamp,
    }
}

/// Deterministic 64-bit hash of a text value (fixed-key SipHash). Two equal strings always get
/// the same key within one build; distinct strings collide with probability about n^2 / 2^65.
pub fn text_hash(bytes: &[u8]) -> i64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish() as i64
}
