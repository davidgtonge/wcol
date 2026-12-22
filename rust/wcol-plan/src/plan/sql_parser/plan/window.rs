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
            ("lag", [arg, offset @ ..]) => shift(arg, -rows(offset)?, cols)?,
            ("lead", [arg, offset @ ..]) => shift(arg, rows(offset)?, cols)?,
            _ => return Err(PlanError::Unsupported(FUNCTIONS)),
        },
        // A MIN or MAX of the one row `k` before is that row's value: LAG's.
        (
            Expr::Agg {
                func: AggFn::Min | AggFn::Max,
                distinct: false,
                arg,
            },
            Some(k),
        ) => shift(arg, -k, cols)?,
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
        at_most: window.at_most,
    })
}

/// `arg`'s value `by` rows on, a plain number's.
fn shift(arg: &Expr<'_>, by: i64, cols: &mut Columns<'_, '_>) -> Result<WindowFunction, PlanError> {
    let column = cols.resolve(arg)?;
    match cols.ty(column) {
        Some(Type::Int | Type::Float) => Ok(WindowFunction::Shift { column, by }),
        _ => Err(PlanError::Unsupported(
            "a window LAG or LEAD of a column that is not a plain number",
        )),
    }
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

/// The rows an aggregate's frame holds. Without a frame clause, as in SQL: to the row's last
/// peer when the window is ordered, else the partition. A rank takes no frame.
fn frame(frame: Option<WindowFrame>, ordered: bool) -> Result<Frame, PlanError> {
    use FrameBound::{CurrentRow, UnboundedFollowing, UnboundedPreceding};
    let peers = match ordered {
        true => Frame::Peers,
        false => Frame::PARTITION,
    };
    match frame {
        None => Ok(peers),
        Some(WindowFrame {
            rows: true,
            start,
            end,
        }) => Ok(Frame::Rows {
            start: offset(start, UnboundedPreceding)?,
            end: offset(end, UnboundedFollowing)?,
        }),
        Some(WindowFrame {
            start: UnboundedPreceding,
            end,
            ..
        }) => match end {
            UnboundedFollowing => Ok(Frame::PARTITION),
            CurrentRow => Ok(peers),
            _ => Err(PlanError::Unsupported(FRAMES)),
        },
        Some(_) => Err(PlanError::Unsupported(FRAMES)),
    }
}

/// A ROWS frame's bound as places on from the row, `None` the partition's edge `unbounded`
/// names.
fn offset(bound: FrameBound, unbounded: FrameBound) -> Result<Option<i64>, PlanError> {
    let places = |rows: u64| i64::try_from(rows).map_err(|_| PlanError::Unsupported(FRAMES));
    match bound {
        bound if bound == unbounded => Ok(None),
        FrameBound::Preceding(rows) => Ok(Some(-places(rows)?)),
        FrameBound::CurrentRow => Ok(Some(0)),
        FrameBound::Following(rows) => Ok(Some(places(rows)?)),
        FrameBound::UnboundedPreceding | FrameBound::UnboundedFollowing => {
            Err(PlanError::Unsupported(FRAMES))
        }
    }
}

const FRAMES: &str = "a RANGE frame other than from the partition's first row to the current row \
                      or its last, or a GROUPS frame";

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
