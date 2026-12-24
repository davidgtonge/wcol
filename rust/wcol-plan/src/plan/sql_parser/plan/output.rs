//! A query's result columns, and their names.

use super::columns::find_column;
use super::{window, Columns, OutputItem, OutputSource, PlanError};
use crate::plan::sql_parser::{AggFn, BinOp, Expr, Ident, SelectItem};
use std::ops::Range;
use wcol_exec::program::types;
use wcol_exec::tasks::finalise::json::Print;

/// Result columns for the `SELECT` list, named as `written` names them: an aggregate query's
/// from `grouped`, each item's key or value and how it prints; a row query's, the column
/// `picked` gives each item (`*`, none, expands to all of the table's), some of `windows`.
pub(super) fn output_items(
    select: &[SelectItem<'_>],
    written: &[SelectItem<'_>],
    cols: &Columns<'_, '_>,
    grouped: Option<Vec<(OutputSource, Print)>>,
    picked: &[Range<u32>],
    windows: &[types::Window],
) -> Result<Vec<OutputItem>, PlanError> {
    let columns = cols.table;
    let mut grouped = grouped.map(Vec::into_iter);
    let mut out = Vec::with_capacity(select.len());
    for (at, (item, written)) in select.iter().zip(written).enumerate() {
        let (source, print) = if let Some(sources) = &mut grouped {
            sources
                .next()
                .ok_or(PlanError::Unsupported("a SELECT item has no value"))?
        } else if item.expr.is_star() {
            for id in picked[at].clone() {
                let column = &columns[id as usize];
                out.push(OutputItem {
                    name: column.name.to_string(),
                    source: OutputSource::Column(id),
                    print: column.print,
                    number: cols.held_as(id),
                });
            }
            continue;
        } else {
            let id = picked[at].start;
            (OutputSource::Column(id), window::print(id, windows, cols))
        };
        let name = match (written.alias, &written.expr) {
            (Some(alias), _) => alias.0.to_string(),
            // A column is named as the table names it, however the query spells it.
            (
                None,
                Expr::Ident(Ident(name))
                | Expr::Qualified {
                    column: Ident(name),
                    ..
                },
            ) => find_column(name, columns)
                .map_or(*name, |id| columns[id as usize].name)
                .to_string(),
            (None, expr) => output_name(expr),
        };
        out.push(OutputItem {
            name,
            source,
            print,
            number: cols.number_kind(&item.expr),
        });
    }
    Ok(out)
}

/// DuckDB's column name for an unaliased expression: `count_star()`, `sum(a)`,
/// `count(DISTINCT a)`, `sum((a + 1))`.
pub(in crate::plan::sql_parser) fn output_name(expr: &Expr<'_>) -> String {
    match expr {
        Expr::Star => "*".to_string(),
        Expr::Ident(Ident(name)) => name.to_string(),
        Expr::Qualified { table, column } => format!("{}.{}", table.0, column.0),
        Expr::Int(value) => value.to_string(),
        Expr::Number(number) => number.double().unwrap_or_default().to_string(),
        Expr::Str(value) => format!("'{value}'"),
        Expr::Agg {
            func: AggFn::Count,
            arg,
            ..
        } if matches!(arg.as_ref(), Expr::Star) => "count_star()".to_string(),
        Expr::Agg {
            func,
            distinct,
            arg,
        } => {
            let name = match func {
                AggFn::Count => "count",
                AggFn::Sum => "sum",
                AggFn::Avg => "avg",
                AggFn::Min => "min",
                AggFn::Max => "max",
                AggFn::ApproxDistinct => "approx_count_distinct",
            };
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{name}({distinct}{})", output_name(arg))
        }
        Expr::Window(window) => window::window_name(window),
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
                BinOp::Rem => "%",
                BinOp::Concat => "||",
            };
            format!("({} {op} {})", output_name(left), output_name(right))
        }
        Expr::Call { name, args } => {
            let args: Vec<String> = args.iter().map(output_name).collect();
            format!("{}({})", name.0.to_ascii_lowercase(), args.join(", "))
        }
        _ => "?column?".to_string(),
    }
}
