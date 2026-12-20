//! A row query's window functions: each a column its rows gain, which the query's root
//! computes over every row before it orders, limits and projects them
//! (`wcol_exec::kernels::window`). A window in a grouped query, in an expression, or of an
//! expression is refused.

use super::super::{AggFn, Expr, FrameBound, Window, WindowFrame};
use super::{output_name, row_column, Column, PlanError};
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::types::{self, AggKind, Frame, SortKey, SortTarget, WindowFunction};
use wcol_exec::tasks::finalise::json::Print;

const FUNCTIONS: &str =
    "a window function other than ROW_NUMBER(), RANK(), DENSE_RANK(), COUNT, SUM and AVG";

/// `window`, in a row query over `columns`, as the column `column` its rows gain.
pub(super) fn plan_window(
    window: &Window<'_>,
    columns: &[Column<'_>],
    column: u32,
) -> Result<types::Window, PlanError> {
    let read = |expr: &Expr<'_>| {
        row_column(
            expr,
            columns,
            "a window's PARTITION BY, ORDER BY or argument that is not a column",
        )
    };
    let function = match &window.function {
        Expr::Call { name, args } if args.is_empty() => {
            match name.0.to_ascii_lowercase().as_str() {
                "row_number" => WindowFunction::RowNumber,
                "rank" => WindowFunction::Rank,
                "dense_rank" => WindowFunction::DenseRank,
                _ => return Err(PlanError::Unsupported(FUNCTIONS)),
            }
        }
        Expr::Agg {
            func,
            distinct: false,
            arg,
        } => {
            let column = match arg.as_ref() {
                Expr::Star => None,
                arg => Some(read(arg)?),
            };
            let number = column.is_some_and(|id| {
                let column = &columns[id as usize];
                column.kind == ColumnKind::Number && column.print == Print::Plain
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
    let order = window.order.iter().map(|item| {
        Ok(SortKey {
            target: SortTarget::Column(read(&item.expr)?),
            descending: item.desc,
            nulls_first: false,
        })
    });
    Ok(types::Window {
        column,
        function,
        partition: window
            .partition
            .iter()
            .map(read)
            .collect::<Result<_, _>>()?,
        order: order.collect::<Result<_, PlanError>>()?,
    })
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
