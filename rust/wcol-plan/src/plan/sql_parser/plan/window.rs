//! A row query's window functions: each a column its rows gain, which the query's root
//! computes over every row before it orders, limits and projects them
//! (`wcol_exec::kernels::window`). It reads columns the scan reads or computes. A window in a
//! grouped query reads the groups from a query the parser nested for it
//! ([`super::super::split`]), or is refused where that cannot name its columns. A window in
//! an expression is a column of a query the parser nested for it ([`super::super::lift`]),
//! and is refused where that cannot name its columns.

use super::super::{AggFn, Expr, FrameBound, Window, WindowFrame};
use super::{output_name, Columns, PlanError};
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::Type;
use wcol_exec::program::types::{self, AggKind, Frame, SortKey, SortTarget, WindowFunction};
use wcol_exec::tasks::finalise::json::Print;

const FUNCTIONS: &str = "a window function other than ROW_NUMBER(), RANK(), DENSE_RANK(), LAG, \
     LEAD, COUNT, SUM and AVG";

/// `window`, in a row query of `cols`, as a column its rows gain: the caller numbers it, after
/// every column the query computes.
pub(super) fn plan_window(
    window: &Window<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<types::Window, PlanError> {
    let function = match (&window.function, one_row_before(window.frame)) {
        // A LAG or LEAD takes no frame, as SQL ignores one.
        (Expr::Call { name, args }, _) => match (name.0.to_ascii_lowercase().as_str(), &args[..]) {
            ("row_number", []) => WindowFunction::RowNumber,
            ("rank", []) => WindowFunction::Rank,
            ("dense_rank", []) => WindowFunction::DenseRank,
            ("lag", [arg, offset @ ..]) => shift(arg, -rows(offset)?, false, cols)?,
            ("lead", [arg, offset @ ..]) => shift(arg, rows(offset)?, false, cols)?,
            _ => return Err(PlanError::Unsupported(FUNCTIONS)),
        },
        // An aggregate of the one row `k` before is that row's value: LAG's.
        (
            Expr::Agg {
                func: func @ (AggFn::Min | AggFn::Max | AggFn::Sum | AggFn::Avg),
                distinct: false,
                arg,
            },
            Some(k),
        ) => shift(arg, -k, *func == AggFn::Avg, cols)?,
        (
            Expr::Agg {
                func,
                distinct: false,
                arg,
            },
            _,
        ) => {
            let column = match arg.as_ref() {
                Expr::Star => None,
                arg => Some(cols.resolve(arg)?),
            };
            let number = column.is_some_and(|id| {
                cols.kind(id) == Some(ColumnKind::Number) && cols.print(id) == Print::Plain
            });
            let kind = match (func, column) {
                (AggFn::Count, None) => AggKind::CountStar,
                (AggFn::Count, Some(_)) => AggKind::Count,
                (AggFn::Sum, _) if number => AggKind::Sum,
                (AggFn::Avg, _) if number => AggKind::Avg,
                (AggFn::Sum | AggFn::Avg, _) => {
                    return Err(PlanError::Unsupported(
                        "a window SUM or AVG of a column that is not a plain number",
                    ))
                }
                _ => return Err(PlanError::Unsupported(FUNCTIONS)),
            };
            let frame = frame(window.frame, !window.order.is_empty())?;
            WindowFunction::Aggregate {
                kind,
                column,
                frame,
            }
        }
        _ => return Err(PlanError::Unsupported(FUNCTIONS)),
    };
    let partition = window.partition.iter().map(|key| cols.resolve(key));
    let partition = partition.collect::<Result<_, _>>()?;
    let order = window.order.iter().map(|item| {
        Ok(SortKey {
            target: SortTarget::Column(cols.resolve(&item.expr)?),
            descending: item.desc,
            nulls_first: false,
        })
    });
    Ok(types::Window {
        column: 0,
        function,
        partition,
        order: order.collect::<Result<_, PlanError>>()?,
    })
}

/// `arg`'s value `by` rows on, a plain number's: a float where `float` must be, as an AVG is.
fn shift(
    arg: &Expr<'_>,
    by: i64,
    float: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<WindowFunction, PlanError> {
    let column = cols.resolve(arg)?;
    match cols.ty(column) {
        Some(Type::Float) => {}
        Some(Type::Int) if !float => {}
        _ => {
            return Err(PlanError::Unsupported(
                "a window LAG or LEAD of a column that is not a plain number, or an AVG of one \
                 row of an integer",
            ))
        }
    }
    Ok(WindowFunction::Shift { column, by })
}

/// A LAG's or LEAD's offset: 1 without one, else a whole number, and no default.
fn rows(offset: &[Expr<'_>]) -> Result<i64, PlanError> {
    match offset {
        [] => Ok(1),
        [Expr::Int(rows)] if *rows >= 0 => Ok(*rows),
        _ => Err(PlanError::Unsupported(
            "a LAG or LEAD but of a whole number of rows, without a default",
        )),
    }
}

/// `k` of a frame of the one row `k` before: `ROWS BETWEEN k PRECEDING AND k PRECEDING`.
fn one_row_before(frame: Option<WindowFrame>) -> Option<i64> {
    match frame? {
        WindowFrame {
            rows: true,
            start: FrameBound::Preceding(start),
            end: FrameBound::Preceding(end),
        } if start == end => i64::try_from(start).ok(),
        _ => None,
    }
}

/// Where an aggregate's frame ends, when it starts at its partition's first row. Without a
/// frame clause, as in SQL: at the row's last peer when the window is ordered, else at the
/// partition's last row. A rank takes no frame.
fn frame(frame: Option<WindowFrame>, ordered: bool) -> Result<Frame, PlanError> {
    use FrameBound::{CurrentRow, UnboundedFollowing, UnboundedPreceding};
    let peers = match ordered {
        true => Frame::Peers,
        false => Frame::Partition,
    };
    Ok(match frame {
        None => peers,
        Some(WindowFrame {
            start: UnboundedPreceding,
            end,
            rows,
        }) => match (end, rows) {
            (UnboundedFollowing, _) => Frame::Partition,
            (CurrentRow, true) => Frame::Row,
            (CurrentRow, false) => peers,
            _ => return Err(PlanError::Unsupported(FRAMES)),
        },
        Some(_) => return Err(PlanError::Unsupported(FRAMES)),
    })
}

const FRAMES: &str =
    "a window frame other than from the partition's first row to the current row or its last";

/// `window`'s result column name, as DuckDB names it.
pub(super) fn window_name(window: &Window<'_>) -> String {
    let mut clauses = Vec::new();
    if !window.partition.is_empty() {
        let keys: Vec<String> = window.partition.iter().map(output_name).collect();
        clauses.push(format!("PARTITION BY {}", keys.join(", ")));
    }
    if !window.order.is_empty() {
        let keys = window.order.iter().map(|item| match item.desc {
            true => format!("{} DESC", output_name(&item.expr)),
            false => output_name(&item.expr),
        });
        clauses.push(format!("ORDER BY {}", keys.collect::<Vec<_>>().join(", ")));
    }
    format!(
        "{} OVER ({})",
        output_name(&window.function),
        clauses.join(" ")
    )
}

#[cfg(test)]
mod tests;
