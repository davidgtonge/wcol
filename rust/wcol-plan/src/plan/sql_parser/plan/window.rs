//! A row query's window functions: each a column its rows gain, which the query's root
//! computes over every row before it orders, limits and projects them
//! (`wcol_exec::kernels::window`). It reads columns the scan reads or computes. A window in a
//! grouped query reads the groups from a query the parser nested for it
//! ([`super::super::split`]), or is refused where that cannot name its columns. A window in
//! an expression is a column of a query the parser nested for it ([`super::super::lift`]),
//! and is refused where that cannot name its columns.

use super::super::{AggFn, Expr, FrameBound, FrameUnit, Function, Window, WindowFrame};
use super::aggregate::reads_numbers;
use super::columns::column_id;
use super::literal::{column_literal, expr_to_literal, ColumnLiteral};
use super::output::output_name;
use super::{sort_key, Columns, Miss, NumberKind, PlanError, Print};
use std::num::NonZeroU64;
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{CastTo, ColumnExpr, Type};
use wcol_exec::program::types::{
    self, Frame, Pick, Rank, SortTarget, WindowAggregate, WindowFunction,
};
use wcol_predicate::Literal;

use NumberKind::{Decimal, Integer, Near, Nearest};

const FUNCTIONS: &str = "a window function other than ROW_NUMBER(), RANK(), DENSE_RANK(), \
     PERCENT_RANK(), CUME_DIST(), NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, COUNT, SUM, AVG, MIN, MAX, \
     BOOL_OR, BOOL_AND and COUNT_IF";

const BUCKETS: &str = "an NTILE of other than a whole number of at least 1";

/// COUNT, SUM or AVG of `arg`, as `func` is, over the frame of `window`.
fn aggregate(
    func: AggFn,
    arg: &Expr<'_>,
    window: &Window<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<WindowFunction, PlanError> {
    let column = match arg {
        Expr::Star => None,
        arg => Some(cols.resolve(arg)?),
    };
    // The places after its point of the numbers a SUM or AVG reads: none of a date's or time's.
    let scale = column
        .filter(|&id| cols.kind(id) == Some(ColumnKind::Number))
        .and_then(|id| match cols.print(id) {
            Print::Decimal { scale } => Some(scale),
            print => print.is_stored().then_some(0),
        });
    let of = match (func, column, scale) {
        (AggFn::Count, None, _) => WindowAggregate::CountStar,
        (AggFn::Count, Some(column), _) => WindowAggregate::Count(column),
        (AggFn::Sum, Some(column), Some(_)) => WindowAggregate::Sum(column),
        (AggFn::Avg, Some(column), Some(scale)) => WindowAggregate::Avg { column, scale },
        (AggFn::Sum | AggFn::Avg, ..) => {
            reads_numbers(func, arg, cols)?;
            return Err(PlanError::Unsupported(
                "a window SUM or AVG of a column that is not a number",
            ));
        }
        _ => return Err(PlanError::Unsupported(FUNCTIONS)),
    };
    let frame = frame(window.frame, !window.order.is_empty())?;
    Ok(WindowFunction::Aggregate { of, frame })
}

/// `window`, in a row query of `cols`, as a column its rows gain: the caller numbers it, after
/// every column the query computes.
pub(super) fn plan_window(
    window: &Window<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<types::Window, PlanError> {
    if let Some(alias) = &window.alias {
        // DuckDB's QUALIFY reads the column.
        let absent = matches!(
            column_id(alias, cols.table),
            Err(Miss::Column(_) | Miss::Table(_) | Miss::NotAName)
        );
        if !absent || !matches!(alias, Expr::Ident(_) | Expr::Qualified { .. }) {
            return Err(PlanError::Unsupported(
                "a QUALIFY by a window's alias that is a column's name too",
            ));
        }
    }
    let ranked = |rank| WindowFunction::Rank {
        rank,
        at_most: window.at_most,
    };
    let function = match &window.function {
        // A rank, a LAG or a LEAD takes no frame, as SQL ignores one.
        Expr::Call { function, args, .. } => match (*function, &args[..]) {
            (Some(Function::RowNumber), []) => ranked(Rank::RowNumber),
            (Some(Function::Rank), []) => ranked(Rank::Rank),
            (Some(Function::DenseRank), []) => ranked(Rank::DenseRank),
            (Some(Function::PercentRank), []) => WindowFunction::PercentRank,
            (Some(Function::CumeDist), []) => WindowFunction::CumeDist,
            (Some(Function::Ntile), [buckets]) => WindowFunction::Ntile {
                buckets: (whole(buckets))
                    .and_then(|buckets| NonZeroU64::new(u64::try_from(buckets).ok()?))
                    .ok_or(PlanError::Unsupported(BUCKETS))?,
            },
            (Some(Function::Lag), [arg, rest @ ..]) => shift(arg, -1, rest, cols)?,
            (Some(Function::Lead), [arg, rest @ ..]) => shift(arg, 1, rest, cols)?,
            (Some(Function::FirstValue), [arg]) => pick(arg, Pick::First, window, cols)?,
            (Some(Function::FirstPresent), [arg]) => pick(arg, Pick::FirstPresent, window, cols)?,
            (Some(Function::LastPresent), [arg]) => pick(arg, Pick::LastPresent, window, cols)?,
            (Some(Function::LastValue), [arg]) => pick(arg, Pick::Last, window, cols)?,
            _ => return Err(PlanError::Unsupported(FUNCTIONS)),
        },
        Expr::Agg {
            func,
            distinct: false,
            arg,
        } => match cols.of_numbers(*func, arg)? {
            AggFn::Min => pick(arg, Pick::Least, window, cols)?,
            AggFn::Max => pick(arg, Pick::Greatest, window, cols)?,
            func => aggregate(func, arg, window, cols)?,
        },
        _ => return Err(PlanError::Unsupported(FUNCTIONS)),
    };
    let partition = window.partition.iter().map(|key| cols.resolve(key));
    let partition = partition.collect::<Result<_, _>>()?;
    let order = window.order.iter().map(|item| {
        Ok(sort_key(
            SortTarget::Column(cols.resolve(&item.expr)?),
            item,
        ))
    });
    Ok(types::Window {
        column: 0,
        function,
        partition,
        order: order.collect::<Result<_, PlanError>>()?,
    })
}

/// LAG or LEAD of `arg`, `by` rows on for each row of its offset, if `rest` has one, and its
/// default after it.
fn shift(
    arg: &Expr<'_>,
    by: i64,
    rest: &[Expr<'_>],
    cols: &mut Columns<'_, '_>,
) -> Result<WindowFunction, PlanError> {
    let column = cols.resolve(arg)?;
    let (rows, default) = match rest {
        [] => (Some(1), None),
        [rows] => (whole(rows), None),
        [rows, default] => {
            // DuckDB rounds it to the DECIMAL's places, which a double does not say.
            let decimal = matches!(cols.number_kind(arg), Decimal | Nearest | Near);
            if decimal && cols.number_kind(default) != Integer {
                return Err(PlanError::Unsupported(
                    "a fraction as the default of a LAG or LEAD of a computed DECIMAL, such as \
                     x * 0.5: write CAST(x AS DOUBLE) * 0.5",
                ));
            }
            (whole(rows), Some(default_for(column, default, cols)?))
        }
        _ => return Err(PlanError::Unsupported(FUNCTIONS)),
    };
    let by = (rows.and_then(|rows| rows.checked_mul(by))).ok_or(PlanError::Unsupported(
        "a LAG or LEAD but of a whole number of rows",
    ))?;
    Ok(WindowFunction::Shift {
        column,
        by,
        default,
    })
}

/// `arg`'s value at one row of `window`'s frame.
fn pick(
    arg: &Expr<'_>,
    row: Pick,
    window: &Window<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<WindowFunction, PlanError> {
    Ok(WindowFunction::Pick {
        column: cols.resolve(arg)?,
        row,
        frame: frame(window.frame, !window.order.is_empty())?,
    })
}

/// The whole number `expr` is written as.
fn whole(expr: &Expr<'_>) -> Option<i64> {
    match expr_to_literal(expr)? {
        Literal::Int(value) => Some(value),
        _ => None,
    }
}

/// The column holding LAG's or LEAD's default `expr`, which DuckDB casts to the type of its
/// `column`. A fraction for an integer column is refused: DuckDB rounds one.
fn default_for(column: u32, expr: &Expr<'_>, cols: &mut Columns<'_, '_>) -> Result<u32, PlanError> {
    const OTHER: PlanError =
        PlanError::Unsupported("a LAG or LEAD default of another type than its column");
    if expr.written_null().is_some() {
        return cols.null_like(column);
    }
    // A date's or time's text, or a DECIMAL's number, in the column's units.
    if !cols.print(column).is_stored() && expr_to_literal(expr).is_some() {
        let ColumnLiteral::Scaled(literal) = column_literal(expr, column, cols)? else {
            return Err(OTHER);
        };
        let units = literal.value().ok_or(OTHER)?;
        return cols.resolve(&Expr::Int(units));
    }
    let default = cols.resolve(expr)?;
    if cols.print(default) != cols.print(column) || cols.kind(default) != cols.kind(column) {
        return Err(OTHER);
    }
    match (cols.ty(column), cols.ty(default)) {
        (Some(Type::Float), Some(Type::Int)) => cols.add(ColumnExpr::Cast {
            column: default,
            to: CastTo::Float,
        }),
        (to, from) if to == from => Ok(default),
        _ => Err(OTHER),
    }
}

/// The rows a window's frame holds. Without a frame clause, as in SQL: to the row's last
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
            unit: FrameUnit::Rows,
            start,
            end,
        }) => Ok(Frame::Rows {
            start: offset(start)?,
            end: offset(end)?,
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

/// A ROWS frame's bound as places on from the row, `None` the partition's edge: its start of a
/// frame's start, and its end of an end, for the parser refuses a frame with them the other way.
fn offset(bound: FrameBound) -> Result<Option<i64>, PlanError> {
    let places = |rows: u64| i64::try_from(rows).map_err(|_| PlanError::Unsupported(FRAMES));
    match bound {
        FrameBound::UnboundedPreceding | FrameBound::UnboundedFollowing => Ok(None),
        FrameBound::Preceding(rows) => Ok(Some(-places(rows)?)),
        FrameBound::CurrentRow => Ok(Some(0)),
        FrameBound::Following(rows) => Ok(Some(places(rows)?)),
    }
}

const FRAMES: &str = "a RANGE frame other than from the partition's first row to the current row \
                      or its last, or a GROUPS frame";

/// The column whose values column `id` holds: itself, or of one of `windows`' the one that it
/// takes them from, if it does.
pub(super) fn column(id: u32, windows: &[types::Window]) -> Option<u32> {
    match windows.iter().find(|window| window.column == id) {
        Some(window) => window.function.picks(),
        None => Some(id),
    }
}

/// How column `id` prints: one of `windows`' that takes another column's values, or SUMs them,
/// as that does, a DECIMAL's sum being one of its scale; any other of theirs, plain.
pub(super) fn print(id: u32, windows: &[types::Window], cols: &Columns<'_, '_>) -> Print {
    let Some(window) = windows.iter().find(|window| window.column == id) else {
        return cols.print(id);
    };
    match window.function {
        WindowFunction::Aggregate {
            of: WindowAggregate::Sum(column),
            ..
        } => match cols.print(column) {
            // A sum of truths is a number.
            Print::Boolean => Print::Plain,
            print => print,
        },
        _ => (window.function.picks()).map_or(Print::Plain, |column| cols.print(column)),
    }
}

/// `window`'s result column name, as DuckDB names it.
pub(super) fn window_name(window: &Window<'_>) -> String {
    let mut clauses = Vec::new();
    if !window.partition.is_empty() {
        let keys: Vec<String> = window.partition.iter().map(output_name).collect();
        clauses.push(format!("PARTITION BY {}", keys.join(", ")));
    }
    if !window.order.is_empty() {
        let keys = window.order.iter().map(|item| {
            let desc = if item.order.descending { " DESC" } else { "" };
            let nulls = if item.order.nulls_first {
                " NULLS FIRST"
            } else {
                ""
            };
            format!("{}{desc}{nulls}", output_name(&item.expr))
        });
        clauses.push(format!("ORDER BY {}", keys.collect::<Vec<_>>().join(", ")));
    }
    clauses.extend(window.frame.and_then(frame_name));
    format!(
        "{} OVER ({})",
        output_name(&window.function),
        clauses.join(" ")
    )
}

/// `frame` as DuckDB names it: the one that an ordered window has without a frame clause has no name,
/// and any other it runs is one of ROWS.
fn frame_name(frame: WindowFrame) -> Option<String> {
    use FrameBound::{CurrentRow, Following, Preceding, UnboundedFollowing, UnboundedPreceding};
    let WindowFrame { unit, start, end } = frame;
    if (unit, start, end) == (FrameUnit::Range, UnboundedPreceding, CurrentRow) {
        return None;
    }
    let name = |bound| match bound {
        UnboundedPreceding => "UNBOUNDED PRECEDING".to_owned(),
        Preceding(rows) => format!("{rows} PRECEDING"),
        CurrentRow => "CURRENT ROW".to_owned(),
        Following(rows) => format!("{rows} FOLLOWING"),
        UnboundedFollowing => "UNBOUNDED FOLLOWING".to_owned(),
    };
    Some(format!("ROWS BETWEEN {} AND {}", name(start), name(end)))
}

#[cfg(test)]
mod tests;
