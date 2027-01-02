//! A query's result columns, and their names.

use super::columns::find_column;
use super::scaled::Groups;
use super::{window, Column, Columns, NumberKind, OutputItem, OutputSource};
use crate::plan::sql_parser::{
    AggFn, BinOp, Expr, Fraction, Function, Ident, Quantile, QuantileAs, QuantileOf, SelectItem,
};
use std::ops::Range;
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types;

/// An aggregate query's result columns, each the key or value of `groups` that `sources` gives a
/// SELECT item, named as `written` names it.
pub(super) fn group_items(
    select: &[SelectItem<'_>],
    written: &[SelectItem<'_>],
    sources: &[OutputSource],
    groups: &Groups,
    cols: &Columns<'_, '_>,
) -> Vec<OutputItem> {
    (select.iter().zip(written).zip(sources))
        .map(|((item, written), &source)| OutputItem {
            name: item_name(written, cols.table),
            source,
            print: groups.print(source, cols),
            number: number(&item.expr, groups.column(source), cols),
        })
        .collect()
}

/// A row query's result columns: the one `picked` gives a SELECT item, some of `windows`, named
/// as `written` names it, or all that it gives a `*`.
pub(super) fn row_items(
    select: &[SelectItem<'_>],
    written: &[SelectItem<'_>],
    picked: &[Range<u32>],
    windows: &[types::Window],
    cols: &Columns<'_, '_>,
) -> Vec<OutputItem> {
    let mut out = Vec::with_capacity(select.len());
    for ((item, written), picked) in select.iter().zip(written).zip(picked) {
        if item.expr.is_star() {
            out.extend(picked.clone().map(|id| {
                let column = &cols.table[id as usize];
                OutputItem {
                    name: column.name.to_string(),
                    source: OutputSource::Column(id),
                    print: column.print,
                    number: (column.kind != ColumnKind::Text).then(|| cols.held_as(id)),
                }
            }));
            continue;
        }
        let id = picked.start;
        let column = window::column(id, windows);
        out.push(OutputItem {
            name: item_name(written, cols.table),
            source: OutputSource::Column(id),
            print: column.map_or(Print::Plain, |id| cols.print(id)),
            number: number(&item.expr, column, cols),
        });
    }
    out
}

/// What DuckDB computes `expr` as, whose values are of the type of `column`'s, if of a column's:
/// `None` of a text. A number a query writes is one, though a column may hold its digits.
fn number(expr: &Expr<'_>, column: Option<u32>, cols: &Columns<'_, '_>) -> Option<NumberKind> {
    let text = column.is_some_and(|id| cols.kind(id) == Some(ColumnKind::Text));
    (matches!(expr, Expr::Number(_)) || !text).then(|| cols.number_kind(expr))
}

/// The name of the result column `item`: its alias, or its expression's name.
fn item_name(item: &SelectItem<'_>, columns: &[Column<'_>]) -> String {
    match (item.alias, &item.expr) {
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
    }
}

/// `arg`, an aggregate's argument, as the query wrote it: without its FILTER, which the parser
/// writes as a `CASE` that has no name.
pub(in crate::plan::sql_parser) fn unfiltered<'e, 'a>(mut arg: &'e Expr<'a>) -> &'e Expr<'a> {
    while let Expr::Case {
        branches,
        otherwise: None,
    } = arg
    {
        let [(_, value)] = branches.as_slice() else {
            break;
        };
        arg = value;
    }
    arg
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
        Expr::Param(param) => param.name.0.to_string(),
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
                AggFn::AnyValue => "any_value",
                AggFn::ApproxDistinct => "approx_count_distinct",
                AggFn::Spread(spread) => spread.name,
                AggFn::Truths(truths) => truths.name,
                AggFn::Quantile(quantile) => return quantile_name(*quantile, &output_name(arg)),
            };
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{name}({distinct}{})", output_name(arg))
        }
        Expr::Window(window) => window::window_name(window),
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Neg if matches!(**right, Expr::Int(_) | Expr::Number(_)) => {
                    return format!("-{}", output_name(right))
                }
                BinOp::Neg => return format!("(-({}))", output_name(right)),
                BinOp::Pair => return format!("{}, {}", output_name(left), output_name(right)),
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
                BinOp::Rem => "%",
                BinOp::Concat => "||",
            };
            format!("({} {op} {})", output_name(left), output_name(right))
        }
        // Unnamed, as a CAST is.
        Expr::Call {
            function: Some(Function::TryCast),
            ..
        } => "?column?".to_string(),
        Expr::Call {
            name,
            function,
            args,
        } => {
            let args: Vec<String> = args.iter().map(output_name).collect();
            let nulls = match function {
                Some(Function::FirstPresent | Function::LastPresent) => " IGNORE NULLS",
                _ => "",
            };
            let name = match function {
                Some(Function::Grouping) => "GROUPING".to_string(),
                // A word of DuckDB's.
                None if name.0.eq_ignore_ascii_case("range") => "\"range\"".to_string(),
                _ => name.0.to_ascii_lowercase(),
            };
            format!("{name}({}{nulls})", args.join(", "))
        }
        _ => "?column?".to_string(),
    }
}

/// The name of `quantile` of the values named `of`: DuckDB's own function, its fraction with the
/// digits written.
fn quantile_name(quantile: Quantile, of: &str) -> String {
    let name = match quantile.of {
        QuantileOf::Continuous => "quantile_cont",
        QuantileOf::Discrete => "quantile_disc",
    };
    let Fraction { units, scale } = quantile.fraction;
    let one = 10i64.pow(scale.into());
    let digits = match scale {
        0 => units.to_string(),
        _ => format!("{}.{:02$}", units / one, units % one, usize::from(scale)),
    };
    match quantile.written {
        QuantileAs::Median => format!("median({of})"),
        QuantileAs::Call => format!("{name}({of}, {digits})"),
        QuantileAs::WithinGroup => format!("{name}({digits} ORDER BY {of})"),
        QuantileAs::WithinGroupAsc => format!("{name}({digits} ORDER BY {of} ASC)"),
    }
}
