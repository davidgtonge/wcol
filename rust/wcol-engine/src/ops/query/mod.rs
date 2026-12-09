//! Query checks and kernels the v2 tasks share: predicate and aggregate validation, the
//! aggregate kind tags, `WHERE` masks, DuckDB's float order and HLL sketches. SQL is planned
//! outside this crate and arrives here as [`crate::program::types`] values.

pub mod batch;
pub mod float_key;
pub mod hll;
pub mod physical_type;

use crate::program::types::{AggExpr, AggKind, Predicate};
pub use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::ColumnKind;
pub use wcol_data::SelectionMask;

/// `LIKE` compares strings; on a numeric column it is an error when the filter is built.
pub fn reject_unsupported_predicates(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
) -> Result<(), String> {
    for predicate in predicates {
        if let Predicate::Like { column, .. } = predicate {
            if catalog.get(*column as usize).map(|c| c.kind) != Some(ColumnKind::Text) {
                return Err("LIKE needs a text column".to_string());
            }
        }
    }
    Ok(())
}

/// The column of the plan's `COUNT(DISTINCT ..)` aggregates. All of them must share one
/// column: it becomes a hidden last group key.
pub fn distinct_column(aggregates: &[AggExpr]) -> Result<Option<u32>, String> {
    let mut column = None;
    for aggregate in aggregates {
        if aggregate.kind != AggKind::CountDistinct {
            continue;
        }
        let this = aggregate.column.ok_or("COUNT(DISTINCT) needs a column")?;
        if column.is_some_and(|c| c != this) {
            return Err("COUNT(DISTINCT) on more than one column is not supported".to_string());
        }
        column = Some(this);
    }
    Ok(column)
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
        && aggregates
            .iter()
            .all(|agg| agg.kind == AggKind::CountDistinct)
        && distinct
            .and_then(|column| catalog.get(column as usize))
            .is_some_and(|column| column.kind == ColumnKind::Text)
}

const KIND_COUNT_STAR: u8 = 0;
const KIND_COUNT: u8 = 1;
const KIND_SUM: u8 = 2;
const KIND_AVG: u8 = 3;
const KIND_MIN: u8 = 4;
const KIND_MAX: u8 = 5;
/// `approx_count_distinct(col)`: count of non-null rows plus an HLL sketch of their values.
pub const KIND_APPROX_DISTINCT: u8 = 6;
/// `COUNT(DISTINCT col)`: in a partial, a count of non-null rows per (groups.., col) key.
pub const KIND_COUNT_DISTINCT: u8 = 7;

pub fn kind_tag(kind: AggKind) -> u8 {
    match kind {
        AggKind::CountStar => KIND_COUNT_STAR,
        AggKind::Count => KIND_COUNT,
        AggKind::Sum => KIND_SUM,
        AggKind::Avg => KIND_AVG,
        AggKind::Min => KIND_MIN,
        AggKind::Max => KIND_MAX,
        AggKind::ApproxDistinct => KIND_APPROX_DISTINCT,
        AggKind::CountDistinct => KIND_COUNT_DISTINCT,
    }
}
