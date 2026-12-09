//! Query checks and kernels the v2 tasks share: predicate and aggregate validation, the
//! aggregate kind tags, `WHERE` masks, DuckDB's float order and HLL sketches. SQL is planned
//! outside this crate and arrives here as [`crate::ir`] values.

pub mod batch;
pub mod float_key;
pub mod hll;
pub mod physical_type;

pub use crate::ir::CatalogColumn;
use crate::ir::{AggExpr, AggKind, ColumnKind, Predicate};
pub use crate::stream::SelectionMask;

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

/// Reject an aggregate the batch kernels cannot run. Row projection is a planner concern.
pub fn validate_aggregate(
    group_by: &[u32],
    aggregates: &[AggExpr],
    catalog: &[CatalogColumn],
) -> Result<(), String> {
    if aggregates.is_empty() {
        return Err("query has no aggregates".to_string());
    }
    distinct_column(aggregates)?;
    for aggregate in aggregates {
        if let Some(column) = aggregate.column {
            // Counting needs only validity, so it works on any column; the rest need numbers.
            if !matches!(aggregate.kind, AggKind::Count | AggKind::CountDistinct) {
                require_number(catalog, column, agg_name(aggregate.kind))?;
            }
        }
    }
    for column in group_by {
        require_groupable(catalog, *column, "group by")?;
    }
    Ok(())
}

fn agg_name(kind: AggKind) -> &'static str {
    match kind {
        AggKind::CountStar | AggKind::Count => "COUNT",
        AggKind::Sum => "SUM",
        AggKind::Avg => "AVG",
        AggKind::Min => "MIN",
        AggKind::Max => "MAX",
        AggKind::ApproxDistinct => "approx_count_distinct",
        AggKind::CountDistinct => "COUNT(DISTINCT)",
    }
}

fn require_groupable(catalog: &[CatalogColumn], column: u32, what: &str) -> Result<(), String> {
    catalog
        .get(column as usize)
        .map(|column| column.kind)
        .ok_or_else(|| format!("{what} column is missing"))?;
    Ok(())
}

fn require_number(catalog: &[CatalogColumn], column: u32, what: &str) -> Result<(), String> {
    let kind = catalog
        .get(column as usize)
        .map(|column| column.kind)
        .ok_or_else(|| format!("{what} column is missing"))?;
    if kind != ColumnKind::Number {
        return Err(format!("{what} on text is not supported"));
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::parquet::open_plan;
    use std::io::{Read, Seek, SeekFrom};
    use std::path::Path;

    #[test]
    fn plans_and_filters_the_flat_fixture() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
        if !path.exists() {
            return;
        }
        let (mut file, plan) = open_plan(&path).unwrap();
        let catalog: Vec<CatalogColumn> = plan
            .leaves
            .iter()
            .map(|leaf| CatalogColumn {
                name: leaf.name.clone(),
                kind: if leaf.physical == 6 || leaf.physical == 7 {
                    ColumnKind::Text
                } else {
                    ColumnKind::Number
                },
                physical: leaf.physical,
                type_length: leaf.type_length,
                max_def: leaf.max_def,
                max_rep: leaf.max_rep,
            })
            .collect();
        let column = catalog
            .iter()
            .position(|c| c.name == "a")
            .expect("fixture column a") as u32;
        let leaf = plan.leaves[column as usize].clone();
        let mut count = 0u64;
        let mut sum = 0i128;
        for chunk in plan.chunks.iter().filter(|chunk| chunk.leaf == column) {
            let mut bytes = vec![0u8; chunk.compressed_size as usize];
            file.seek(SeekFrom::Start(chunk.start)).unwrap();
            file.read_exact(&mut bytes).unwrap();
            let limits = crate::formats::parquet::ScanLimits::for_batch_rows(64);
            let mut scan = crate::formats::parquet::NumericScan::begin_with_limits(
                leaf.clone(),
                chunk.codec,
                limits,
                chunk.compressed_size as u32,
                Some(chunk.rows as u64),
            )
            .unwrap();
            scan.push_compressed(&bytes).unwrap();
            while let Some((values, nulls)) = scan.next_owned(64).unwrap() {
                for (value, present) in values.iter().zip(nulls.iter()) {
                    if *present != 0 && *value > 5 {
                        count += 1;
                        sum += i128::from(*value);
                    }
                }
            }
        }
        assert_eq!(count, 2);
        assert_eq!(sum, 17);
    }
}
