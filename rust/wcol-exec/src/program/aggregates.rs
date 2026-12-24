//! What the tasks and the planner check of a program's aggregates, the aggregate kind tags, and
//! how a text value becomes a `COUNT(DISTINCT)` key.

use crate::program::types::{AggExpr, AggKind, Spread};
use wcol_data::catalog::{CatalogColumn, ColumnKind};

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
/// `COUNT(DISTINCT col)`: in a partial, a state per (groups.., col) pair that nothing reads: a
/// pair counts once when its value is present.
pub const KIND_COUNT_DISTINCT: u8 = 7;
/// The four [`Spread`]s, of one state ([`wcol_aggregate::schema::SPREADS`]).
pub const KIND_VAR_POP: u8 = 8;
pub const KIND_VAR_SAMP: u8 = 9;
pub const KIND_STDDEV_POP: u8 = 10;
pub const KIND_STDDEV_SAMP: u8 = 11;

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
        AggKind::Spread(Spread::VarPop) => KIND_VAR_POP,
        AggKind::Spread(Spread::VarSamp) => KIND_VAR_SAMP,
        AggKind::Spread(Spread::StddevPop) => KIND_STDDEV_POP,
        AggKind::Spread(Spread::StddevSamp) => KIND_STDDEV_SAMP,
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
