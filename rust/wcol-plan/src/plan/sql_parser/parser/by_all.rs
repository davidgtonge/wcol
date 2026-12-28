//! `GROUP BY ALL`, as DuckDB reads it: the SELECT items that hold no aggregate and read a column
//! are the keys. A constant is none, so beside no key and no aggregate the query keeps every row.
//! `ORDER BY ALL` is every item, in order. Pure rewrites of the items into what `GROUP BY` or
//! `ORDER BY` would list.

use super::super::inline::has_window;
use super::super::unnest::{nests, reads};
use super::super::walk::children;
use super::{Expr, OrderItem, SelectItem, Source, Written};

pub(super) struct All<'a> {
    pub keys: Vec<Expr<'a>>,
    /// Whether the query has groups: keys, or an aggregate.
    pub grouped: bool,
}

/// The keys of `select`, or why it cannot be grouped by all.
pub(super) fn keys<'a>(select: &[SelectItem<'a>]) -> Result<All<'a>, &'static str> {
    let mut keys = Vec::new();
    let mut aggregated = false;
    for (at, SelectItem { expr, .. }) in (1i64..).zip(select) {
        if matches!(expr, Expr::Star | Expr::StarOf { .. }) {
            return Err("GROUP BY ALL of a *: name its columns");
        }
        let Holds { aggregate, column } = holds(expr);
        aggregated |= aggregate;
        match (aggregate, column) {
            (true, true) => {
                return Err(
                    "GROUP BY ALL of an item with both an aggregate and a column outside one",
                )
            }
            (false, true) if has_window(expr) => {
                return Err("GROUP BY ALL of a window over columns, without an aggregate")
            }
            // A copy of a nested query would run twice: its item is named by its place.
            (false, true) if reads(expr, &nests) => keys.push(Expr::Int(at)),
            (false, true) => keys.push(expr.clone()),
            (_, false) => {}
        }
    }
    let grouped = aggregated || !keys.is_empty();
    // One that depends on the row would be a key, which only the tables' columns say.
    if !grouped && select.iter().any(|item| reads(&item.expr, &nests)) {
        return Err("GROUP BY ALL of subqueries and constants alone");
    }
    Ok(All { keys, grouped })
}

/// Each item `query` selects, by its place; a set operation's are its first operand's.
pub(super) fn order<'a>(
    query: &Written<'_>,
    desc: bool,
    nulls_first: bool,
) -> Result<Vec<OrderItem<'a>>, &'static str> {
    let mut first = query;
    while let Source::SetOp(op) = &first.from.source {
        first = &op.operands[0].query;
    }
    let place = |(at, item): (i64, &SelectItem<'_>)| match item.expr {
        Expr::Star | Expr::StarOf { .. } => Err("ORDER BY ALL of a *: name its columns"),
        _ => Ok(OrderItem {
            expr: Expr::Int(at),
            desc,
            nulls_first,
        }),
    };
    (1i64..).zip(&first.select).map(place).collect()
}

/// What an expression holds: an aggregate, and a column outside every aggregate. A window's own
/// function is no aggregate; what it reads of the groups counts.
struct Holds {
    aggregate: bool,
    column: bool,
}

fn holds(expr: &Expr<'_>) -> Holds {
    let parts = match expr {
        Expr::Agg { .. } => {
            return Holds {
                aggregate: true,
                column: false,
            }
        }
        Expr::Ident(_) | Expr::Qualified { .. } => {
            return Holds {
                aggregate: false,
                column: true,
            }
        }
        Expr::Window(window) => (children(&window.function).into_iter())
            .chain(&window.partition)
            .chain(window.order.iter().map(|item| &item.expr))
            .collect(),
        _ => children(expr),
    };
    let none = Holds {
        aggregate: false,
        column: false,
    };
    parts.into_iter().map(holds).fold(none, |all, part| Holds {
        aggregate: all.aggregate || part.aggregate,
        column: all.column || part.column,
    })
}
