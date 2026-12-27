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
use wcol_exec::program::types::{
    AggKind, AggValue, Apply, GroupValue, Operand, Window, WindowFunction,
};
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

/// The Parquet column of each of a row query's result columns `results`, in order: a scanned or
/// computed one stored as `catalog` says, a window's as its function makes it ([`exported`]).
pub fn row_export(
    catalog: &[CatalogColumn],
    windows: &[Window],
    results: &[ResultColumn],
) -> WcolResult<Vec<ExportColumn>> {
    let columns = results.iter().map(|result| {
        let window = windows.iter().find(|window| window.column == result.column);
        let held = match window {
            Some(window) => window_held(window, catalog)?,
            None => held(result.column, catalog)?,
        };
        Ok(exported(result, held))
    });
    columns.collect()
}

/// The Parquet column of `result`, whose values are held as `held`: it means what it prints as. A
/// column that prints as its file types it keeps that type whole, a text's annotation or a
/// DECIMAL's precision; the catalog types a computed one as the integer the scan holds, so only
/// its result column says it is a DATE, which is an INT32, or a TIMESTAMP.
fn exported(result: &ResultColumn, held: ExportColumn) -> ExportColumn {
    let physical = match result.print {
        Print::Date => PhysicalType::Int32,
        _ => held.physical,
    };
    let logical = match print(held.logical) == result.print {
        true => held.logical,
        false => logical(result.print, physical),
    };
    ExportColumn {
        name: result.name.clone(),
        physical,
        logical,
        ..held
    }
}

/// How a file holds the values of catalog column `id`.
fn held(id: u32, catalog: &[CatalogColumn]) -> WcolResult<ExportColumn> {
    let column = catalog
        .get(id as usize)
        .ok_or_else(|| format!("export column {id} is not in the catalog"))?;
    Ok(ExportColumn {
        name: String::new(),
        optional: column.max_def > 0,
        physical: column.physical,
        type_length: column.type_length,
        logical: column.logical,
        field_id: None,
    })
}

/// How a file holds a number computed: an INT64 or a DOUBLE, `optional` where it may be NULL.
fn number(physical: PhysicalType, optional: bool) -> ExportColumn {
    ExportColumn {
        name: String::new(),
        optional,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    }
}

/// How a file holds the values of `window`: a rank or count is INT64, PERCENT_RANK and CUME_DIST
/// are DOUBLE, a SUM of integers or booleans is INT64, other SUMs and AVG are DOUBLE, and a SUM or
/// AVG of no value is NULL. One that takes a column's values is typed as it, a plain number's as
/// its SUM is, and NULL where it takes none.
fn window_held(window: &Window, catalog: &[CatalogColumn]) -> WcolResult<ExportColumn> {
    if let Some(column) = window.function.picks() {
        let column = held(column, catalog)?;
        let physical = match column.physical {
            PhysicalType::Int32 => PhysicalType::Int64,
            PhysicalType::Float => PhysicalType::Double,
            physical => physical,
        };
        return Ok(ExportColumn {
            optional: true,
            physical,
            ..column
        });
    }
    Ok(match window.function {
        _ if sums_integers(window, catalog)? => number(PhysicalType::Int64, true),
        WindowFunction::Aggregate {
            kind: AggKind::Sum | AggKind::Avg,
            ..
        } => number(PhysicalType::Double, true),
        WindowFunction::PercentRank | WindowFunction::CumeDist => {
            number(PhysicalType::Double, false)
        }
        _ => number(PhysicalType::Int64, false),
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
/// `SELECT` order, then one Parquet file of them, each held as [`group_held`] says.
pub fn export_steps(
    merge: &Merge,
    columns: &[ResultColumn],
    catalog: &[CatalogColumn],
    format: ExportFormat,
) -> WcolResult<Vec<CoordinatorStep>> {
    let mut steps = finalize_steps(merge)?;
    let export = columns.iter().map(|result| {
        let held = group_held(row_operand(merge, result.column), merge, catalog)?;
        Ok(exported(result, held))
    });
    let export = export.collect::<WcolResult<_>>()?;
    steps.push(CoordinatorStep::Project(
        columns.iter().map(|c| c.column).collect(),
    ));
    steps.push(CoordinatorStep::Parquet {
        format,
        columns: export,
    });
    Ok(steps)
}

/// What column `column` of a finalized group's row holds: its keys, then its aggregates, then the
/// values computed from them.
fn row_operand(merge: &Merge, column: u32) -> Operand {
    let keys = merge.aggregate.group_by.len() as u32;
    let aggregates = merge.aggregate.aggregates.len() as u32;
    match column.checked_sub(keys) {
        None => Operand::Key(column),
        Some(at) if at < aggregates => Operand::Aggregate(at),
        Some(at) => Operand::Computed(at - aggregates),
    }
}

/// How a file holds `operand` of `merge`'s groups, as the finaliser types it: a key as its column,
/// a float widened to DOUBLE; a count, a SUM of integers or booleans, and an integer's MIN or MAX
/// an INT64; an AVG and a float's aggregates a DOUBLE; a text's MIN or MAX text; an expression a
/// DOUBLE where [`ValueOp::floats`] makes it a float, else an INT64. All but a count may be NULL.
///
/// [`ValueOp::floats`]: wcol_exec::program::types::ValueOp::floats
fn group_held(
    operand: Operand,
    merge: &Merge,
    catalog: &[CatalogColumn],
) -> WcolResult<ExportColumn> {
    let (int, float) = (PhysicalType::Int64, PhysicalType::Double);
    let aggregate = &merge.aggregate;
    let missing = || format!("{operand:?} is not in the plan");
    let of_column = |id: u32| {
        let column = held(id, catalog)?;
        Ok::<_, WcolError>(match PhysicalType::is_float(column.physical) {
            true => number(float, true),
            false => ExportColumn {
                optional: true,
                logical: Logical::None,
                ..column
            },
        })
    };
    Ok(match operand {
        Operand::Int(_) => number(int, true),
        Operand::Float(_) => number(float, true),
        Operand::Key(at) => of_column(*aggregate.group_by.get(at as usize).ok_or_else(missing)?)?,
        Operand::Aggregate(at) => {
            let agg = aggregate.aggregates.get(at as usize).ok_or_else(missing)?;
            match agg.kind.value() {
                AggValue::Count => number(int, false),
                AggValue::Float => number(float, true),
                AggValue::OfColumn => {
                    let column = of_column(agg.column.ok_or("aggregate has no column")?)?;
                    let sums = agg.kind == AggKind::Sum && column.physical != float;
                    match sums || PhysicalType::is_integer(column.physical) {
                        true => number(int, true),
                        false => column,
                    }
                }
            }
        }
        Operand::Computed(at) => match aggregate.computed.get(at as usize).ok_or_else(missing)? {
            GroupValue::AddMultiple(sum) => {
                group_held(Operand::Aggregate(sum.base), merge, catalog)?
            }
            // A key the group key left out: an integer, as the scan computed it.
            GroupValue::KeyPlus { .. } | GroupValue::Constant(_) => number(int, true),
            GroupValue::Apply(Apply { op, left, right }) => {
                let floats = |side| {
                    let held = group_held(side, merge, catalog)?;
                    Ok::<_, WcolError>(PhysicalType::is_float(held.physical))
                };
                let physical = match op.floats(floats(*left)?, floats(*right)?) {
                    true => float,
                    false => int,
                };
                number(physical, true)
            }
        },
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
