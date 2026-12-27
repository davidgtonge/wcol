//! What the client sees: result column names and the finaliser's steps.
//!
//! Nodes ship partial state. The graph's finaliser task merges it, turns the groups into rows
//! (keys at columns `0..k`, aggregates at `k + i`, then the values computed from them), and
//! runs the plan's sort and limit. Its row frames come back to the coordinator, which prints
//! them under these names ([`wcol_exec::tasks::finalise::json`]). Nothing here orders, windows
//! or merges anything: a row root's steps name the windows it computes.

use crate::plan::column_types::{logical, print};
use crate::plan::logical::Limit;
use crate::plan::physical_plan::{Merge, Shape, Sink, WcolPhysicalPlan};
use crate::plan::refusal::refused;
use crate::plan::sql_parser::{OutputItem, OutputSource};
use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType, TimeUnit};
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress, WcolColumn};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::program::types::{AggKind, Apply, GroupValue, Operand, Window, WindowFunction};
use wcol_exec::program::types::{SortKey, SortTarget};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportColumn, ExportFormat};

/// Result columns for `plan` under the frontend's `SELECT` list `output`. An aggregate's row
/// holds its keys, then its aggregates; a footer answer's, its aggregates.
pub fn result_columns(
    plan: &WcolPhysicalPlan,
    output: &[OutputItem],
) -> WcolResult<Vec<ResultColumn>> {
    let keys = match plan {
        WcolPhysicalPlan::Footer { .. } => 0,
        WcolPhysicalPlan::Scans(plan) => match &plan.shape {
            Shape::Gather(merge) | Shape::Hash { merge, .. } => {
                merge.aggregate.group_by.len() as u32
            }
            Shape::Parts { .. }
            | Shape::Rows { .. }
            | Shape::HashWindows { .. }
            | Shape::RangeSort { .. } => return row_result_columns(output),
        },
    };
    output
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
                print: item.print,
            })
        })
        .collect()
}

/// A row query's result columns: each `SELECT` item prints the scan column it names.
pub fn row_result_columns(output: &[OutputItem]) -> WcolResult<Vec<ResultColumn>> {
    output
        .iter()
        .map(|item| match item.source {
            OutputSource::Column(column) => Ok(ResultColumn {
                name: item.name.clone(),
                column,
                print: item.print,
            }),
            OutputSource::Key(_) | OutputSource::Aggregate(_) => Err(misfit(item)),
        })
        .collect()
}

/// The planner's own mistake: a query's shape and its `SELECT` list are planned together.
fn misfit(item: &OutputItem) -> WcolError {
    format!("result column {} does not fit the plan", item.name).into()
}

/// A sort, when `sort` orders anything, then a limit, when there is one.
fn order_steps(sort: Vec<SortKey>, limit: Option<Limit>) -> Vec<CoordinatorStep> {
    let sort = (!sort.is_empty()).then_some(CoordinatorStep::Sort(sort));
    let limit = limit.map(|Limit { skip, fetch }| CoordinatorStep::Limit { skip, fetch });
    sort.into_iter().chain(limit).collect()
}

/// A row root's steps: its `windows`, then `sort`, `limit` and `project` over the rows it
/// gathers, then its Parquet file, if it writes one ([`row_file`]).
pub fn row_steps(
    windows: &[Window],
    sort: &[SortKey],
    limit: Option<Limit>,
    project: Option<&[u32]>,
    file: Option<CoordinatorStep>,
) -> Vec<CoordinatorStep> {
    let windows = (!windows.is_empty()).then(|| CoordinatorStep::Window(windows.to_vec()));
    let mut steps: Vec<_> = windows.into_iter().collect();
    steps.extend(order_steps(sort.to_vec(), limit));
    steps.extend(project.map(|project| CoordinatorStep::Project(project.to_vec())));
    steps.extend(file);
    steps
}

/// A window root's steps over every window task's rows: [`row_steps`] without the `windows`,
/// which the tasks computed. A task sends an integer SUM as `i64`, or as exact text where one
/// of its own outgrew it, so a root that orders the rows is told which columns are such sums:
/// it orders them as integers, and any other text as bytes.
pub fn window_root_steps(
    windows: &[Window],
    catalog: &[CatalogColumn],
    sort: &[SortKey],
    limit: Option<Limit>,
    project: Option<&[u32]>,
    file: Option<CoordinatorStep>,
) -> WcolResult<Vec<CoordinatorStep>> {
    let mut sums = Vec::new();
    for window in windows {
        if sums_integers(window, catalog)? {
            sums.push(window.column);
        }
    }
    let told = (!sort.is_empty() && !sums.is_empty()).then_some(CoordinatorStep::IntegerSums(sums));
    let mut steps: Vec<_> = told.into_iter().collect();
    steps.extend(row_steps(&[], sort, limit, project, file));
    Ok(steps)
}

/// A window task's steps, before a root runs [`window_root_steps`] over every
/// task's rows: its `windows`, then, under a LIMIT, its first `skip + fetch` rows by `sort`
/// (any, unsorted), then the columns the root reads, `project`'s and `sort`'s.
pub fn window_task_steps(
    windows: &[Window],
    sort: &[SortKey],
    limit: Option<Limit>,
    project: Option<&[u32]>,
) -> Vec<CoordinatorStep> {
    let mut steps = vec![CoordinatorStep::Window(windows.to_vec())];
    if let Some(Limit {
        skip,
        fetch: Some(fetch),
    }) = limit
    {
        let first = Limit {
            skip: 0,
            fetch: Some(skip.saturating_add(fetch)),
        };
        steps.extend(order_steps(sort.to_vec(), Some(first)));
    }
    if let Some(project) = project {
        let sorted = sort.iter().filter_map(|key| match key.target {
            SortTarget::Column(column) => Some(column),
            SortTarget::Aggregate(_) => None,
        });
        let mut read = project.to_vec();
        read.extend(sorted.filter(|column| !project.contains(column)));
        steps.push(CoordinatorStep::Project(read));
    }
    steps
}

/// A row root's Parquet file for a Parquet `sink`, of the result columns `results`
/// ([`row_export`]).
pub fn row_file(
    sink: Sink,
    catalog: &[CatalogColumn],
    windows: &[Window],
    results: &[ResultColumn],
) -> WcolResult<Option<CoordinatorStep>> {
    let Sink::Parquet(format) = sink else {
        return Ok(None);
    };
    Ok(Some(CoordinatorStep::Parquet {
        format,
        columns: row_export(catalog, windows, results)?,
    }))
}

/// The Parquet column of each of a row query's result columns `results`, in order and under its
/// name: a scanned or computed one stored as `catalog` says, a window's as its function makes
/// it, and each meaning what it prints as. The catalog types a computed column as the integer
/// the scan holds, so only its result column says it is a DATE or a TIMESTAMP.
pub fn row_export(
    catalog: &[CatalogColumn],
    windows: &[Window],
    results: &[ResultColumn],
) -> WcolResult<Vec<ExportColumn>> {
    let columns = results.iter().map(|result| {
        let column = match (windows.iter()).find(|window| window.column == result.column) {
            Some(window) => window_export(window, catalog)?,
            None => export_column(result.column, catalog)?,
        };
        // A scanned column that prints as its file types it keeps that type whole: a text's
        // annotation, a DECIMAL's precision.
        let (physical, logical) = match print(column.logical) == result.print {
            true => (column.physical, column.logical),
            false => printed(result.print, column.physical),
        };
        Ok(ExportColumn {
            name: result.name.clone(),
            physical,
            logical,
            ..column
        })
    });
    columns.collect()
}

/// How a file stores and types values that print as `print`, held as `physical`: a DATE is an
/// INT32, whatever integer held its days.
fn printed(print: Print, physical: PhysicalType) -> (PhysicalType, Logical) {
    let physical = match print {
        Print::Date => PhysicalType::Int32,
        _ => physical,
    };
    (physical, logical(print, physical))
}

/// The Parquet column of `window`, which [`row_export`] names: a rank or count is INT64,
/// PERCENT_RANK and CUME_DIST are DOUBLE, a SUM of integers or booleans is INT64, other SUMs and
/// AVG are DOUBLE, and a SUM or AVG of no value is NULL. One that takes a column's values is typed
/// as it, a plain number's as its SUM is, and NULL where it takes none.
fn window_export(window: &Window, catalog: &[CatalogColumn]) -> WcolResult<ExportColumn> {
    if let Some(column) = window.function.picks() {
        let column = export_column(column, catalog)?;
        let physical = match column.physical {
            PhysicalType::Int32 if column.logical != Logical::Date => PhysicalType::Int64,
            PhysicalType::Float => PhysicalType::Double,
            physical => physical,
        };
        return Ok(ExportColumn {
            optional: true,
            physical,
            ..column
        });
    }
    let (physical, optional) = match window.function {
        _ if sums_integers(window, catalog)? => (PhysicalType::Int64, true),
        WindowFunction::Aggregate {
            kind: AggKind::Sum | AggKind::Avg,
            ..
        } => (PhysicalType::Double, true),
        WindowFunction::PercentRank | WindowFunction::CumeDist => (PhysicalType::Double, false),
        _ => (PhysicalType::Int64, false),
    };
    Ok(ExportColumn {
        name: String::new(),
        optional,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    })
}

/// Whether `window` is a SUM of integers or booleans, which may outgrow `i64`. The scans'
/// catalog holds every column a window reads, their computed columns too: one it lacks is the
/// planner's mistake, not a float.
fn sums_integers(window: &Window, catalog: &[CatalogColumn]) -> WcolResult<bool> {
    let WindowFunction::Aggregate {
        kind: AggKind::Sum,
        column: Some(column),
        ..
    } = window.function
    else {
        return Ok(false);
    };
    let summed = catalog
        .get(column as usize)
        .ok_or_else(|| format!("window column {column} is not in the catalog"))?;
    Ok(!PhysicalType::is_float(summed.physical))
}

/// The finalizer's steps for an aggregate: the truth HAVING keeps its groups by, when a count
/// does not bound them; its sort, with sort targets moved onto the finalized row columns; and
/// its limit.
pub fn finalize_steps(merge: &Merge) -> WcolResult<Vec<CoordinatorStep>> {
    let group_by = &merge.aggregate.group_by;
    let keys = group_by.len() as u32;
    let values = keys + merge.aggregate.aggregates.len() as u32;
    let truth = merge.aggregate.having.truth();
    let keep = truth.map(|at| CoordinatorStep::Keep(values + at));
    let sort = merge
        .sort
        .iter()
        .map(|key| {
            let column = match key.target {
                SortTarget::Aggregate(index) => keys + index,
                SortTarget::Column(column) => group_by
                    .iter()
                    .position(|&c| c == column)
                    .ok_or_else(|| format!("sort column {column} is not a group key"))?
                    as u32,
            };
            Ok(SortKey {
                target: SortTarget::Column(column),
                ..key.clone()
            })
        })
        .collect::<WcolResult<Vec<_>>>()?;
    Ok(keep
        .into_iter()
        .chain(order_steps(sort, merge.limit))
        .collect())
}

/// An aggregate export's finalizer steps: [`finalize_steps`], then the result columns in
/// `SELECT` order, then one Parquet file. Columns are typed from the source: group keys keep
/// their Parquet type (floats widen to DOUBLE, as the finalizer does); counts, a `SUM` of
/// integers or booleans, and integer `MIN` / `MAX` are INT64; `AVG` and float aggregates are
/// DOUBLE; a text's `MIN` or `MAX` is text. A computed value is typed as its base, an expression
/// as the finaliser types it ([`floats`]). A DATE key, `MIN` or `MAX` is an INT32. Each has the
/// logical type it prints as.
pub fn export_steps(
    merge: &Merge,
    columns: &[ResultColumn],
    catalog: &[CatalogColumn],
    format: ExportFormat,
) -> WcolResult<Vec<CoordinatorStep>> {
    let (group_by, aggregates) = (&merge.aggregate.group_by, &merge.aggregate.aggregates);
    let mut steps = finalize_steps(merge)?;
    let leaf = |column: u32| {
        catalog
            .get(column as usize)
            .ok_or_else(|| format!("column {column} is not in the catalog"))
    };
    let float = PhysicalType::is_float;
    let mut export = Vec::with_capacity(columns.len());
    for result in columns {
        let index = result.column as usize;
        let (physical, type_length, optional) = if index < group_by.len() {
            let source = leaf(group_by[index])?;
            if float(source.physical) {
                (PhysicalType::Double, 0, true)
            } else {
                (source.physical, source.type_length, true)
            }
        } else {
            let at = index - group_by.len();
            let missing = || format!("result column {} is not in the plan", result.name);
            let base = match at.checked_sub(aggregates.len()) {
                None => Some(at),
                Some(at) => match merge.aggregate.computed.get(at).ok_or_else(missing)? {
                    GroupValue::AddMultiple(sum) => Some(sum.base as usize),
                    // A key the group key left out: an integer, as the scan computed it; an
                    // expression, as the finaliser types it.
                    GroupValue::KeyPlus { .. } | GroupValue::Constant(_) | GroupValue::Apply(_) => {
                        None
                    }
                },
            };
            let Some(base) = base else {
                let value = Operand::Computed((at - aggregates.len()) as u32);
                export.push(ExportColumn {
                    name: result.name.clone(),
                    optional: true,
                    physical: if floats(value, merge, catalog) {
                        PhysicalType::Double
                    } else {
                        PhysicalType::Int64
                    },
                    type_length: 0,
                    logical: logical(result.print, PhysicalType::Int64),
                    field_id: None,
                });
                continue;
            };
            let agg = aggregates.get(base).ok_or_else(missing)?;
            match agg.kind {
                AggKind::CountStar
                | AggKind::Count
                | AggKind::CountDistinct
                | AggKind::ApproxDistinct => (PhysicalType::Int64, 0, false),
                AggKind::Avg | AggKind::VarPop | AggKind::VarSamp => {
                    (PhysicalType::Double, 0, true)
                }
                AggKind::Sum | AggKind::Min | AggKind::Max => {
                    let column = agg.column.ok_or("aggregate has no column")?;
                    let source = leaf(column)?;
                    match source.physical {
                        PhysicalType::Float | PhysicalType::Double => {
                            (PhysicalType::Double, 0, true)
                        }
                        PhysicalType::Int32 | PhysicalType::Int64 => (PhysicalType::Int64, 0, true),
                        _ if agg.kind == AggKind::Sum => (PhysicalType::Int64, 0, true),
                        physical => (physical, source.type_length, true),
                    }
                }
            }
        };
        let (physical, logical) = printed(result.print, physical);
        export.push(ExportColumn {
            name: result.name.clone(),
            optional,
            physical,
            type_length,
            logical,
            field_id: None,
        });
    }
    steps.push(CoordinatorStep::Project(
        columns.iter().map(|c| c.column).collect(),
    ));
    steps.push(CoordinatorStep::Parquet {
        format,
        columns: export,
    });
    Ok(steps)
}

/// Whether `operand` of `merge`'s groups is a float, as the finaliser types it: an AVG, a
/// float's SUM, MIN or MAX, a float key, or an expression [`ValueOp::floats`] makes one.
fn floats(operand: Operand, merge: &Merge, catalog: &[CatalogColumn]) -> bool {
    let aggregate = &merge.aggregate;
    let float = |column: Option<u32>| {
        let column = column.and_then(|column| catalog.get(column as usize));
        column.is_some_and(|column| PhysicalType::is_float(column.physical))
    };
    match operand {
        Operand::Key(at) => float(aggregate.group_by.get(at as usize).copied()),
        Operand::Aggregate(at) => {
            (aggregate.aggregates.get(at as usize)).is_some_and(|agg| match agg.kind {
                AggKind::Avg | AggKind::VarPop | AggKind::VarSamp => true,
                AggKind::Sum | AggKind::Min | AggKind::Max => float(agg.column),
                AggKind::Count
                | AggKind::CountStar
                | AggKind::CountDistinct
                | AggKind::ApproxDistinct => false,
            })
        }
        Operand::Computed(at) => match aggregate.computed.get(at as usize) {
            Some(&GroupValue::Apply(Apply { op, left, right })) => {
                op.floats(floats(left, merge, catalog), floats(right, merge, catalog))
            }
            _ => false,
        },
        Operand::Int(_) => false,
        Operand::Float(_) => true,
    }
}

/// The Parquet column of catalog column `id`, under its catalog name.
fn export_column(id: u32, catalog: &[CatalogColumn]) -> WcolResult<ExportColumn> {
    let column = catalog
        .get(id as usize)
        .ok_or_else(|| format!("export column {id} is not in the catalog"))?;
    Ok(ExportColumn {
        name: column.name.clone(),
        optional: column.max_def > 0,
        physical: column.physical,
        type_length: column.type_length,
        logical: column.logical,
        field_id: None,
    })
}

/// Refuse a job's own export of `items` unless its files say what each is: the Parquet writer
/// annotates a DATE and a TIMESTAMP and no other logical type, and Parquet counts no seconds.
/// (A step's table needs no annotation: the planner that typed it reads it back,
/// [`typed_step`](super::column_types::typed_step).)
pub(crate) fn check_exported(items: &[OutputItem]) -> WcolResult<()> {
    let unsaid = |item: &&OutputItem| match item.print {
        Print::Plain | Print::Date => false,
        Print::Timestamp { unit, .. } => unit == TimeUnit::Seconds,
        Print::Decimal { .. } | Print::Time { .. } | Print::Uuid => true,
    };
    items.iter().find(unsaid).map_or(Ok(()), |item| {
        let message = format!(
            "cannot export {}: WCOL writes Parquet's DATE and TIMESTAMP and no other logical type",
            item.name
        );
        Err(refused(message))
    })
}

/// `batch` as the WCS1 row frames a root task sends, ended.
pub fn row_frames(batch: OwnedWcolBatch) -> WcolResult<Vec<u8>> {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch)?;
    egress.push_end()?;
    egress.drain_to_vec()
}

/// The selected values of I64 column `column` in WCS1 row frames, which must end, in frame
/// order.
pub fn i64_column_values(wcs: &[u8], column: u32) -> WcolResult<Vec<i64>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(wcs)?;
    ingress.finish_feed()?;
    let mut values = Vec::new();
    for batch in ingress.take_batches() {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let Some(WcolColumn::I64 { values: ids, .. }) =
            view.columns.iter().find(|c| c.column() == column)
        else {
            return Err(format!("row frames have no integer column {column}").into());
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

#[cfg(test)]
mod tests;
