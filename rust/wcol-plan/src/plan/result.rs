//! What the client sees: result column names and the finaliser's steps.
//!
//! Nodes ship partial state. The graph's finaliser task merges it, turns the groups into rows
//! (keys at columns `0..k`, aggregates at `k + i`, then the values computed from them), and
//! runs the plan's sort and limit. Its row frames come back to the coordinator, which prints
//! them under these names ([`wcol_exec::tasks::finalise::json`]). Nothing here orders, windows
//! or merges anything.

use crate::plan::physical_plan::{OpKind, WcolPhysicalPlan};
use crate::plan::sql_parser::{OutputItem, OutputSource};
use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress, WcolColumn};
use wcol_exec::program::types::{AggExpr, AggKind, GroupValue};
use wcol_exec::program::types::{SortKey, SortTarget};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportColumn};
use wcol_exec::tasks::finalise::json::ResultColumn;

/// The aggregate under a plan's coordinator operators: group keys and aggregates.
fn plan_aggregate(plan: &WcolPhysicalPlan) -> Option<(&[u32], &[AggExpr])> {
    plan.operators.iter().find_map(|op| match &op.kind {
        OpKind::FinalAggregate {
            group_by,
            aggregates,
            ..
        } => Some((group_by.as_slice(), aggregates.as_slice())),
        OpKind::MetadataAggregate { aggregates, .. } => Some((&[][..], aggregates.as_slice())),
        _ => None,
    })
}

/// Result columns for `plan`. `output` is the frontend's `SELECT` list; without one an
/// aggregate is its keys then its aggregates, and a row query is the columns it emits.
pub fn result_columns(
    plan: &WcolPhysicalPlan,
    output: Option<&[OutputItem]>,
    column_names: &[String],
) -> Result<Vec<ResultColumn>, String> {
    let name = |column: u32| {
        column_names
            .get(column as usize)
            .cloned()
            .unwrap_or_else(|| format!("#{column}"))
    };
    let keys = plan_aggregate(plan).map(|(group_by, _)| group_by.len() as u32);
    match (output, keys) {
        (Some(output), None) => return row_result_columns(output),
        (Some(output), Some(keys)) => {
            return output
                .iter()
                .map(|item| {
                    let column = match item.source {
                        OutputSource::Key(index) => index,
                        OutputSource::Aggregate(index) => keys + index,
                        OutputSource::Column(_) => return Err(misfit(item)),
                    };
                    Ok(ResultColumn {
                        name: item.name.clone(),
                        column,
                    })
                })
                .collect();
        }
        (None, _) => {}
    }
    if let Some((group_by, aggregates)) = plan_aggregate(plan) {
        let keys = group_by
            .iter()
            .enumerate()
            .map(|(index, &column)| ResultColumn {
                name: name(column),
                column: index as u32,
            });
        let aggs = aggregates
            .iter()
            .enumerate()
            .map(|(index, agg)| ResultColumn {
                name: aggregate_name(agg, &name),
                column: (group_by.len() + index) as u32,
            });
        return Ok(keys.chain(aggs).collect());
    }
    // A row query emits its coordinator projection, or else the decoded columns.
    let emitted = plan
        .operators
        .iter()
        .rev()
        .find_map(|op| match &op.kind {
            OpKind::Project { columns } if op.node.is_none() => Some(columns.clone()),
            _ => None,
        })
        .or_else(|| {
            plan.operators.iter().find_map(|op| match &op.kind {
                OpKind::Decode { groups } => groups.first().map(|group| group.columns.clone()),
                _ => None,
            })
        })
        .unwrap_or_default();
    Ok(emitted
        .into_iter()
        .map(|column| ResultColumn {
            name: name(column),
            column,
        })
        .collect())
}

/// A row query's result columns: each `SELECT` item prints the scan column it names.
pub fn row_result_columns(output: &[OutputItem]) -> Result<Vec<ResultColumn>, String> {
    output
        .iter()
        .map(|item| match item.source {
            OutputSource::Column(column) => Ok(ResultColumn {
                name: item.name.clone(),
                column,
            }),
            OutputSource::Key(_) | OutputSource::Aggregate(_) => Err(misfit(item)),
        })
        .collect()
}

fn misfit(item: &OutputItem) -> String {
    format!("result column {} does not fit the plan", item.name)
}

/// DuckDB's name for an unaliased aggregate: `count_star()`, `sum(a)`, `sum((a + 1))`.
fn aggregate_name(agg: &AggExpr, name: &impl Fn(u32) -> String) -> String {
    let arg = agg.column.map(name).unwrap_or_default();
    let arg = match agg.offset {
        0 => arg,
        offset if offset > 0 => format!("({arg} + {offset})"),
        offset => format!("({arg} - {})", -i16::from(offset)),
    };
    match agg.kind {
        AggKind::CountStar => "count_star()".to_string(),
        AggKind::Count => format!("count({arg})"),
        AggKind::CountDistinct => format!("count(DISTINCT {arg})"),
        AggKind::Sum => format!("sum({arg})"),
        AggKind::Avg => format!("avg({arg})"),
        AggKind::Min => format!("min({arg})"),
        AggKind::Max => format!("max({arg})"),
        AggKind::ApproxDistinct => format!("approx_count_distinct({arg})"),
    }
}

/// The finalizer's steps for an aggregate plan: the plan's coordinator sort and limit, with
/// sort targets moved onto the finalized row columns. `None` for a plan with no aggregate.
pub fn finalize_steps(plan: &WcolPhysicalPlan) -> Option<Result<Vec<CoordinatorStep>, String>> {
    let (group_by, _) = plan_aggregate(plan)?;
    let keys = group_by.len() as u32;
    let steps = crate::plan::coordinator_fragment::coordinator_steps(plan)
        .into_iter()
        .filter_map(|step| match step {
            CoordinatorStep::Sort(sort) => Some(
                sort.into_iter()
                    .map(|key| {
                        let column = match key.target {
                            SortTarget::Aggregate(index) => keys + index,
                            SortTarget::Column(column) => {
                                group_by.iter().position(|&c| c == column).ok_or_else(|| {
                                    format!("sort column {column} is not a group key")
                                })? as u32
                            }
                        };
                        Ok(SortKey {
                            target: SortTarget::Column(column),
                            ..key
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()
                    .map(CoordinatorStep::Sort),
            ),
            step @ CoordinatorStep::Limit { .. } => Some(Ok(step)),
            CoordinatorStep::Project(_)
            | CoordinatorStep::Parquet { .. }
            | CoordinatorStep::RowsById { .. }
            | CoordinatorStep::Json { .. } => None,
        })
        .collect();
    Some(steps)
}

/// An aggregate export's finalizer steps: [`finalize_steps`], then the result columns in
/// `SELECT` order, then one Parquet file. Columns are typed from the source: group keys keep
/// their Parquet type (floats widen to DOUBLE, as the finalizer does); counts and integer
/// `SUM` / `MIN` / `MAX` are INT64; `AVG` and float aggregates are DOUBLE. A computed value is
/// typed as its base.
pub fn export_steps(
    plan: &WcolPhysicalPlan,
    columns: &[ResultColumn],
    catalog: &[wcol_data::catalog::CatalogColumn],
    target_row_group_rows: u32,
) -> Result<Vec<CoordinatorStep>, String> {
    let (group_by, aggregates) = plan_aggregate(plan).ok_or("export plan has no aggregate")?;
    let mut steps = finalize_steps(plan).ok_or("export plan has no aggregate")??;
    let leaf = |column: u32| {
        catalog
            .get(column as usize)
            .ok_or_else(|| format!("column {column} is not in the catalog"))
    };
    use wcol_parquet::physical_type;
    use wcol_parquet::physical_type::{DOUBLE, INT64};
    let float = physical_type::is_float;
    let mut export = Vec::with_capacity(columns.len());
    for result in columns {
        let index = result.column as usize;
        let (physical, type_length, optional) = if index < group_by.len() {
            let source = leaf(group_by[index])?;
            if float(source.physical) {
                (DOUBLE, 0, true)
            } else {
                (source.physical, source.type_length, true)
            }
        } else {
            let at = index - group_by.len();
            let missing = || format!("result column {} is not in the plan", result.name);
            let base = match at.checked_sub(aggregates.len()) {
                None => Some(at),
                Some(at) => match plan.final_computed().get(at).ok_or_else(missing)? {
                    GroupValue::AddMultiple(sum) => Some(sum.base as usize),
                    // A key the group key left out: an integer, as the scan computed it.
                    GroupValue::KeyPlus { .. } | GroupValue::Constant(_) => None,
                },
            };
            let Some(base) = base else {
                export.push(ExportColumn {
                    name: result.name.clone(),
                    optional: true,
                    physical: INT64,
                    type_length: 0,
                });
                continue;
            };
            let agg = aggregates.get(base).ok_or_else(missing)?;
            match agg.kind {
                AggKind::CountStar
                | AggKind::Count
                | AggKind::CountDistinct
                | AggKind::ApproxDistinct => (INT64, 0, false),
                AggKind::Avg => (DOUBLE, 0, true),
                AggKind::Sum | AggKind::Min | AggKind::Max => {
                    let column = agg.column.ok_or("aggregate has no column")?;
                    let source = leaf(column)?;
                    if float(source.physical) {
                        (DOUBLE, 0, true)
                    } else if physical_type::is_integer(source.physical) {
                        (INT64, 0, true)
                    } else {
                        return Err(format!("cannot export {} of a text column", result.name));
                    }
                }
            }
        };
        export.push(ExportColumn {
            name: result.name.clone(),
            optional,
            physical,
            type_length,
        });
    }
    steps.push(CoordinatorStep::Project(
        columns.iter().map(|c| c.column).collect(),
    ));
    steps.push(CoordinatorStep::Parquet {
        target_row_group_rows,
        columns: export,
    });
    Ok(steps)
}

/// `batch` as the WCS1 row frames a root task sends, ended.
pub fn row_frames(batch: OwnedWcolBatch) -> Result<Vec<u8>, String> {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).map_err(|err| err.to_string())?;
    egress.push_end().map_err(|err| err.to_string())?;
    egress.drain_to_vec().map_err(|err| err.to_string())
}

/// The selected values of I64 column `column` in WCS1 row frames, which must end, in frame
/// order.
pub fn i64_column_values(wcs: &[u8], column: u32) -> Result<Vec<i64>, String> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(wcs).map_err(|err| err.to_string())?;
    ingress.finish_feed().map_err(|err| err.to_string())?;
    let mut values = Vec::new();
    for batch in ingress.take_batches() {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let Some(WcolColumn::I64 { values: ids, .. }) =
            view.columns.iter().find(|c| c.column() == column)
        else {
            return Err(format!("row frames have no integer column {column}"));
        };
        let mask = batch.effective_selection_mask();
        values.extend(
            (0..view.row_count)
                .filter(|&row| mask.is_selected(row))
                .map(|row| ids.get(row)),
        );
    }
    Ok(values)
}
