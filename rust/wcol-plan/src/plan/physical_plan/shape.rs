//! Checks of a logical plan, and the answers its shape alone decides: a footer-only answer,
//! and a row top-k.

use super::*;
use wcol_exec::program::types::{check_aggregates, GroupValue};

/// Check `plan` before it is placed: an aggregate has keys or aggregates, each aggregate's
/// column suits it, each computed value reads aggregates or a key, the scan's columns are ascending,
/// every column an operator reads is scanned, and each sort key names a column, aggregate or
/// computed value of the body's rows.
pub(super) fn check(plan: &WcolLogicalPlan) -> Result<(), PlanError> {
    if plan.columns.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(PlanError::Unsupported("scan columns are not ascending"));
    }
    // A computed column reads a scanned column or one computed before it.
    let mut available = plan.columns.clone();
    for column in &plan.computed {
        let mut inputs = column.expr.inputs();
        if available.contains(&column.id) || inputs.any(|id| !available.contains(&id)) {
            return Err(PlanError::Unsupported(
                "a computed column reads a column not before it",
            ));
        }
        available.push(column.id);
    }
    let scanned = |column: &u32| available.contains(column);
    // The filter runs before the scan computes its columns.
    if !plan
        .filter
        .iter()
        .all(|predicate| plan.columns.binary_search(&predicate.column()).is_ok())
    {
        return Err(PlanError::Unsupported(
            "a filter on a column the scan does not read",
        ));
    }
    let read: Vec<u32> = match &plan.body {
        Body::Rows { project } => project.iter().flatten().copied().collect(),
        Body::Aggregate(agg) => {
            if agg.group_by.is_empty() && agg.aggregates.is_empty() {
                return Err(PlanError::Unsupported("empty aggregate"));
            }
            check_aggregates(&agg.aggregates).map_err(PlanError::Aggregates)?;
            let reads = |index: u32| (index as usize) < agg.aggregates.len();
            if !agg.computed.iter().all(|c| match *c {
                GroupValue::AddMultiple(m) => reads(m.base) && reads(m.times),
                GroupValue::KeyPlus { key, .. } => (key as usize) < agg.group_by.len(),
                GroupValue::Constant(_) => true,
            }) {
                return Err(PlanError::Unsupported(
                    "a computed value reads no aggregate or key",
                ));
            }
            agg.group_by
                .iter()
                .copied()
                .chain(agg.aggregates.iter().filter_map(|agg| agg.column))
                .collect()
        }
    };
    if !read.iter().all(scanned) {
        return Err(PlanError::Unsupported(
            "operator column is not available from the scan",
        ));
    }
    let sortable = |key: &SortKey| match (&plan.body, key.target) {
        (Body::Rows { .. }, SortTarget::Column(column)) => scanned(&column),
        (Body::Rows { .. }, SortTarget::Aggregate(_)) => false,
        (Body::Aggregate(agg), SortTarget::Column(column)) => agg.group_by.contains(&column),
        (Body::Aggregate(agg), SortTarget::Aggregate(index)) => {
            (index as usize) < agg.aggregates.len() + agg.computed.len()
        }
    };
    if !plan.sort.iter().all(sortable) {
        return Err(PlanError::Unsupported(
            "sort key is neither a column nor an aggregate of the rows",
        ));
    }
    Ok(())
}

/// What a footer-only plan answers: each aggregate's value.
pub(super) struct MetadataAnswer {
    aggregates: Vec<AggExpr>,
    values: Vec<i64>,
}

/// An ungrouped, unfiltered aggregate the footer answers alone: `COUNT(*)` from row counts,
/// `MIN`/`MAX` of an integer column from every chunk's statistics. A column with any chunk
/// lacking trustworthy bounds (see [`int_range`]) is read instead.
pub(super) fn metadata_answer(
    plan: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<MetadataAnswer>, PlanError> {
    let Some(agg) = plan.aggregate() else {
        return Ok(None);
    };
    let after = !plan.sort.is_empty() || plan.limit.is_some();
    let kept = !plan.filter.is_empty() || agg.having.is_some();
    if after || !agg.group_by.is_empty() || agg.aggregates.is_empty() || kept {
        return Ok(None);
    }
    // Only the aggregated columns may be read; anything else needs the rows.
    if plan.columns.iter().any(|column| {
        !agg.aggregates
            .iter()
            .any(|aggregate| aggregate.column == Some(*column))
    }) {
        return Ok(None);
    }
    let table = find_table(metadata, &plan.table)?;
    let mut rows = 0u64;
    for object in &table.objects {
        let mut seen = BTreeMap::<u32, u64>::new();
        for chunk in &object.chunks {
            seen.entry(chunk.row_group).or_insert(chunk.rows);
        }
        for count in seen.values() {
            rows = rows.checked_add(*count).ok_or(PlanError::Overflow)?;
        }
    }
    let rows = i64::try_from(rows).map_err(|_| PlanError::Overflow)?;
    let mut values = Vec::with_capacity(agg.aggregates.len());
    for aggregate in &agg.aggregates {
        let value = match (aggregate.kind, aggregate.column, aggregate.offset) {
            (AggKind::CountStar, None, _) => rows,
            (kind @ (AggKind::Min | AggKind::Max), Some(column), 0)
                if matches!(metadata.leaf_physical.get(column as usize), Some(1 | 2)) =>
            {
                match (kind, table_int_range(table, column)) {
                    (_, None) => return Ok(None),
                    (AggKind::Min, Some((min, _))) => min,
                    (_, Some((_, max))) => max,
                }
            }
            _ => return Ok(None),
        };
        values.push(value);
    }
    Ok(Some(MetadataAnswer {
        aggregates: agg.aggregates.clone(),
        values,
    }))
}

/// `column`'s integer `(min, max)` over the whole table, when every chunk of it has bounds.
fn table_int_range(table: &TableMeta, column: u32) -> Option<(i64, i64)> {
    let mut chunks = table
        .objects
        .iter()
        .flat_map(|object| &object.chunks)
        .filter(|chunk| chunk.column == column)
        .peekable();
    chunks.peek()?;
    chunks.try_fold((i64::MAX, i64::MIN), |(lo, hi), chunk| {
        chunk.int_range.map(|(min, max)| (lo.min(min), hi.max(max)))
    })
}

pub(super) fn build_metadata_plan(answer: MetadataAnswer) -> Result<WcolPhysicalPlan, PlanError> {
    let plan = WcolPhysicalPlan {
        root: 0,
        computed: Vec::new(),
        operators: vec![Operator {
            id: 0,
            node: None,
            kind: OpKind::MetadataAggregate {
                aggregates: answer.aggregates,
                values: answer.values,
            },
            inputs: Vec::new(),
        }],
        fetches: Vec::new(),
        logical_reads: Vec::new(),
        metrics: PlannerMetrics {
            nodes: Vec::new(),
            request_count: 0,
            logical_bytes: 0,
            fetched_bytes: 0,
            over_read_bytes: 0,
            over_read_ppm: 0,
            hash_reducers: 1,
            estimated_distinct_groups: 0,
            estimated_group_bytes: 0,
        },
    };
    audit(&plan, &PhysicalPlannerConfig::default())?;
    Ok(plan)
}

/// A row query's sort keys and how many of its first rows it keeps, when it keeps a sorted
/// prefix of rows: each node's top-k is then all the coordinator needs.
pub(super) fn row_topk_spec(plan: &WcolLogicalPlan) -> Option<(Vec<SortKey>, u64)> {
    // A node's rows are final only for a row query: below an aggregate a per-node top-k
    // would drop rows that still have to be grouped.
    let Some(Limit {
        skip,
        fetch: Some(fetch),
    }) = plan.limit
    else {
        return None;
    };
    let rows = plan.aggregate().is_none() && !plan.sort.is_empty();
    rows.then(|| (plan.sort.clone(), skip.saturating_add(fetch)))
}
