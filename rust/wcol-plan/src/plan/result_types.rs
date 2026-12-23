//! What each column of an answer holds, decided as the query is planned and never by the values
//! it gives: what a host that hands typed rows on ([`crate::plan::job_plan::JobPlan::Json`]'s
//! `types`) tells its reader before the first row. The physical types are those a Parquet export
//! of the same query writes ([`merge_export`], [`row_export`]); the rest is how each prints.

use wcol_data::catalog::{CatalogColumn, TimeUnit};
use wcol_data::error::WcolResult;
use wcol_data::{RowBatchWcsIngress, WcolColumn};
use wcol_exec::program::types::{AggKind, Window, WindowFunction};
use wcol_exec::tasks::finalise::coordinator::ExportColumn;
use wcol_exec::tasks::finalise::json::{Print, ResultColumn};
use wcol_parquet::physical_type::{BYTE_ARRAY, DOUBLE, FLOAT, INT32, INT64};

use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::physical_plan::{Shape, WcolPhysicalPlan};
use crate::plan::result::{merge_export, row_export};

/// A result column's type. An integer or a decimal is exact: a value past it is an error, not
/// another type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultType {
    Bool,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    /// Days since 1970-01-01.
    Date,
    /// Time since midnight.
    Time {
        unit: TimeUnit,
        utc: bool,
    },
    /// Time since 1970-01-01 00:00: an instant if `utc`.
    Timestamp {
        unit: TimeUnit,
        utc: bool,
    },
    /// An integer counting units of 10^-scale.
    Decimal {
        precision: u8,
        scale: u8,
    },
    /// A double that counts units of 10^-scale until it is divided: the average of a DECIMAL.
    ScaledFloat {
        scale: u8,
    },
    /// 16 bytes.
    Uuid,
}

/// Parquet's code of BOOLEAN, which the planner has no other use for.
const BOOLEAN: i32 = 0;

/// The digits of a sum of DECIMALs, as DuckDB types it.
const SUM_DIGITS: u8 = 38;

fn result_type(export: &ExportColumn, print: Print, sum: bool) -> ResultType {
    match print {
        Print::Plain => match export.physical {
            BOOLEAN if sum => ResultType::Int64,
            BOOLEAN => ResultType::Bool,
            INT32 => ResultType::Int32,
            INT64 => ResultType::Int64,
            FLOAT => ResultType::Float32,
            DOUBLE => ResultType::Float64,
            _ => ResultType::Text,
        },
        Print::Decimal { scale } if export.physical == DOUBLE => ResultType::ScaledFloat { scale },
        Print::Decimal { scale } => ResultType::Decimal {
            precision: match export.physical {
                _ if sum => SUM_DIGITS,
                INT32 => 9,
                _ => 18,
            },
            scale,
        },
        Print::Date => ResultType::Date,
        Print::Time { unit, utc } => ResultType::Time { unit, utc },
        Print::Timestamp { unit, utc } => ResultType::Timestamp { unit, utc },
        Print::Uuid => ResultType::Uuid,
    }
}

/// The types of `columns`, the result columns of `plan`, which `exec` runs.
pub(crate) fn result_types(
    plan: &WcolPhysicalPlan,
    exec: &ExecutionPlan,
    columns: &[ResultColumn],
) -> WcolResult<Vec<ResultType>> {
    let plan = match (plan, exec) {
        (WcolPhysicalPlan::Footer { .. }, ExecutionPlan::Footer(rows)) => {
            return held_types(rows, columns)
        }
        (WcolPhysicalPlan::Scans(plan), _) => plan,
        _ => return Err("a footer's answer with a graph to run".into()),
    };
    let catalog = catalog(exec);
    let (Shape::Gather(merge) | Shape::Hash { merge, .. }) = &plan.shape else {
        let windows = match &plan.shape {
            Shape::Rows { windows, .. } | Shape::HashWindows { windows, .. } => &windows[..],
            _ => &[],
        };
        return row_types(catalog, windows, columns);
    };
    let export = merge_export(merge, columns, catalog)?;
    let keys = merge.aggregate.group_by.len();
    let sum = |column: u32| {
        let aggregate = (column as usize).checked_sub(keys);
        let aggregate = aggregate.and_then(|at| merge.aggregate.aggregates.get(at));
        aggregate.is_some_and(|agg| agg.kind == AggKind::Sum)
    };
    Ok((export.iter().zip(columns))
        .map(|(export, column)| result_type(export, column.print, sum(column.column)))
        .collect())
}

/// The types of a row query's result `columns`.
pub(crate) fn row_types(
    catalog: &[CatalogColumn],
    windows: &[Window],
    columns: &[ResultColumn],
) -> WcolResult<Vec<ResultType>> {
    let export = row_export(catalog, windows, columns)?;
    let boolean = |column: u32| {
        catalog
            .get(column as usize)
            .is_some_and(|column| column.physical == BOOLEAN)
    };
    Ok((export.iter().zip(columns))
        .map(|(export, column)| {
            // An export types a window over booleans as a DOUBLE; its values are integers.
            match windows.iter().find(|window| window.column == column.column) {
                Some(window) if window.function.picks().is_some_and(boolean) => ResultType::Bool,
                Some(window) if summed(window).is_some_and(boolean) => ResultType::Int64,
                _ => result_type(export, column.print, false),
            }
        })
        .collect())
}

/// The column `window` sums, if it is a SUM.
fn summed(window: &Window) -> Option<u32> {
    match window.function {
        WindowFunction::Aggregate {
            kind: AggKind::Sum,
            column,
            ..
        } => column,
        _ => None,
    }
}

/// The types of the one row a plan holds itself, read from its values: the one place a type is not
/// the plan's to say yet (`docs/arrow.md`).
pub(crate) fn held_types(rows: &[u8], columns: &[ResultColumn]) -> WcolResult<Vec<ResultType>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    let batches = ingress.take_batches();
    let mut storage = Vec::new();
    let held = batches.first().map(|batch| batch.view_with(&mut storage));
    let physical = |column: u32| {
        let held = held.iter().flat_map(|view| view.columns);
        match { held }.find(|held| held.column() == column) {
            Some(WcolColumn::F64 { .. }) => DOUBLE,
            Some(WcolColumn::Utf8 { .. }) => BYTE_ARRAY,
            _ => INT64,
        }
    };
    let typed = columns.iter().map(|column| {
        let export = ExportColumn {
            name: String::new(),
            optional: true,
            physical: physical(column.column),
            type_length: 0,
            date: false,
        };
        result_type(&export, column.print, false)
    });
    Ok(typed.collect())
}

/// The catalog the result's rows are numbered by: a join's, or the scans'.
pub(crate) fn catalog(exec: &ExecutionPlan) -> &[CatalogColumn] {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return &[];
    };
    let joined = tasks.iter().find_map(|task| match &task.program {
        TaskProgram::Join(join) => Some(&join.catalog[..]),
        _ => None,
    });
    let scanned = tasks.iter().find_map(|task| match &task.program {
        TaskProgram::Scan(scan) => Some(&scan.catalog[..]),
        _ => None,
    });
    joined.or(scanned).unwrap_or(&[])
}
