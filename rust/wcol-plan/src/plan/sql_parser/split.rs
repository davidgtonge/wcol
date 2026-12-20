//! A query whose windows the planner cannot run where they stand, split into queries it runs,
//! as if they had been written nested: a grouped query's windows read its groups from the
//! grouped query nested in it, and an expression over a window reads the window from the row
//! query nested in it. Either nested query runs as a step that writes a table
//! ([`super::Nesting::Table`]). A pure rewrite of the syntax tree as the parser closes the
//! query, so that the query it nests takes the next id, before its reader's; a query of
//! another shape, or whose columns cannot all be named, is left as written, which the planner
//! refuses.

use super::inline::{children, children_mut, grouped, has_window};
use super::lower::same_name;
use super::{Expr, Ident, OrderItem, PResult, Query, Scope, SelectItem, Source, Written};

/// Names of the columns a split adds to the query it nests, which SQL cannot write: a group's
/// value, and a window's, apart, as the second split reads the first's.
const GROUPS: [&str; 8] = ["#g0", "#g1", "#g2", "#g3", "#g4", "#g5", "#g6", "#g7"];
const WINDOWS: [&str; 8] = ["#w0", "#w1", "#w2", "#w3", "#w4", "#w5", "#w6", "#w7"];

/// The nested query's SELECT list, and its reader's, with its reader's ORDER BY.
struct Parts<'a> {
    inner: Vec<SelectItem<'a>>,
    outer: Vec<SelectItem<'a>>,
    order: Vec<OrderItem<'a>>,
}

/// `query`, its groups split from its windows, then its windows from the expressions over
/// them; `close` numbers each query it nests.
pub(super) fn split<'a>(
    query: Written<'a>,
    mut close: impl FnMut() -> PResult<usize>,
) -> PResult<Written<'a>> {
    let query = match split_groups(&query) {
        Some(parts) => nest(query, parts, &mut close)?,
        None => query,
    };
    match split_windows(&query) {
        Some(parts) => nest(query, parts, &mut close),
        None => Ok(query),
    }
}

/// `query`'s groups, each item without a window and each value a window reads, and the row
/// query over them that computes its windows, which read them by name.
fn split_groups<'a>(query: &Written<'a>) -> Option<Parts<'a>> {
    let windowed = query.select.iter().any(|item| has_window(&item.expr));
    // An ordinal key counts the items as written, which the grouped query no longer holds.
    let ordinal = query.group_by.iter().any(|key| matches!(key, Expr::Int(_)));
    if !windowed || !grouped(query) || query.distinct || ordinal {
        return None;
    }
    let mut inner: Vec<_> = (query.select.iter())
        .filter(|item| !has_window(&item.expr))
        .cloned()
        .collect();
    let (outer, order) = lift_all(query, &mut inner, lift_groups)?;
    Some(Parts {
        inner,
        outer,
        order,
    })
}

/// A row query's windows, each a column of the query nested in it beside the columns its
/// other expressions read, and its expressions over them.
fn split_windows<'a>(query: &Written<'a>) -> Option<Parts<'a>> {
    let within = |expr: &Expr<'_>| has_window(expr) && !matches!(expr, Expr::Window(_));
    let nested = query.select.iter().any(|item| within(&item.expr));
    if !nested || grouped(query) || query.distinct {
        return None;
    }
    let mut windows = Vec::new();
    let (outer, order) = lift_all(query, &mut windows, lift_windows)?;
    let mut inner = Vec::new();
    let read = (outer.iter().map(|item| &item.expr))
        .chain((order.iter().map(|item| &item.expr)).filter(|e| !is_alias(e, &query.select)));
    for expr in read {
        columns(expr, &windows, &mut inner)?;
    }
    inner.extend(windows);
    Some(Parts {
        inner,
        outer,
        order,
    })
}

/// `query`'s SELECT list and ORDER BY, each expression but an alias `lift`ed into `inner`;
/// `None` if a window has no name, as DuckDB's for it is not its column's.
fn lift_all<'a>(
    query: &Written<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    lift: impl Fn(&mut Expr<'a>, &mut Vec<SelectItem<'a>>) -> Option<()>,
) -> Option<(Vec<SelectItem<'a>>, Vec<OrderItem<'a>>)> {
    let mut outer = query.select.clone();
    for item in &mut outer {
        if has_window(&item.expr) && item.alias.is_none() {
            return None;
        }
        lift(&mut item.expr, inner)?;
    }
    let mut order = query.order_by.clone();
    for item in (order.iter_mut()).filter(|item| !is_alias(&item.expr, &query.select)) {
        lift(&mut item.expr, inner)?;
    }
    Some((outer, order))
}

/// `query` reading `parts.inner` as a query nested in it, which takes its FROM, WHERE,
/// GROUP BY and HAVING; its WITH stays, for both to read.
fn nest<'a>(
    mut query: Written<'a>,
    parts: Parts<'a>,
    close: &mut impl FnMut() -> PResult<usize>,
) -> PResult<Written<'a>> {
    let with = std::mem::take(&mut query.from.with);
    let inner = Query {
        distinct: false,
        select: parts.inner,
        order_by: Vec::new(),
        offset: None,
        limit: None,
        ..query.clone()
    };
    let source = Source::Nested {
        id: close()?,
        query: Box::new(inner),
        columns: Vec::new(),
    };
    Ok(Query {
        distinct: false,
        select: parts.outer,
        from: Scope { with, source },
        where_: None,
        group_by: Vec::new(),
        having: None,
        order_by: parts.order,
        ..query
    })
}

/// `expr` over groups, each part without a window but a literal a column of `inner`, read by
/// name, and each window's arguments, keys and order too.
fn lift_groups<'a>(expr: &mut Expr<'a>, inner: &mut Vec<SelectItem<'a>>) -> Option<()> {
    match expr {
        Expr::Star | Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Null => Some(()),
        Expr::Window(window) => {
            let window = &mut **window;
            (children_mut(&mut window.function).into_iter())
                .chain(&mut window.partition)
                .chain(window.order.iter_mut().map(|item| &mut item.expr))
                .try_for_each(|part| lift_groups(part, inner))
        }
        _ if has_window(expr) => {
            (children_mut(expr).into_iter()).try_for_each(|child| lift_groups(child, inner))
        }
        _ => {
            *expr = Expr::Ident(column(expr, inner, &GROUPS)?);
            Some(())
        }
    }
}

/// `expr`, each window in it a column of `windows`, read by name.
fn lift_windows<'a>(expr: &mut Expr<'a>, windows: &mut Vec<SelectItem<'a>>) -> Option<()> {
    if let Expr::Window(_) = expr {
        *expr = Expr::Ident(column(expr, windows, &WINDOWS)?);
        return Some(());
    }
    (children_mut(expr).into_iter()).try_for_each(|child| lift_windows(child, windows))
}

/// The name of the item of `items` that is `expr`, added under the next of `names` if none is.
fn column<'a>(
    expr: &Expr<'a>,
    items: &mut Vec<SelectItem<'a>>,
    names: &[&'static str],
) -> Option<Ident<'a>> {
    if let Some(item) = items.iter().find(|item| item.expr == *expr) {
        return name(item);
    }
    let named = |item: &&SelectItem<'_>| item.alias.is_some_and(|alias| names.contains(&alias.0));
    let alias = Ident(names.get(items.iter().filter(named).count())?);
    items.push(SelectItem {
        expr: expr.clone(),
        alias: Some(alias),
    });
    Some(alias)
}

/// Each column `expr` reads, but a window of `windows`, added to `items` if new; `None` for
/// `*`.
fn columns<'a>(
    expr: &Expr<'a>,
    windows: &[SelectItem<'a>],
    items: &mut Vec<SelectItem<'a>>,
) -> Option<()> {
    match expr {
        Expr::Star => return None,
        Expr::Ident(name) if windows.iter().any(|item| item.alias == Some(*name)) => {}
        Expr::Ident(_) | Expr::Qualified { .. } if items.iter().all(|item| item.expr != *expr) => {
            items.push(SelectItem {
                expr: expr.clone(),
                alias: None,
            });
        }
        _ => {}
    }
    (children(expr).into_iter()).try_for_each(|child| columns(child, windows, items))
}

/// The name an item gives its column, if it is a column's or it has an alias.
fn name<'a>(item: &SelectItem<'a>) -> Option<Ident<'a>> {
    match (&item.alias, &item.expr) {
        (Some(alias), _) => Some(*alias),
        (None, Expr::Ident(name) | Expr::Qualified { column: name, .. }) => Some(*name),
        _ => None,
    }
}

/// Whether `expr` names one of `select`'s aliases, which an ORDER BY reads first.
fn is_alias(expr: &Expr<'_>, select: &[SelectItem<'_>]) -> bool {
    let Expr::Ident(name) = expr else {
        return false;
    };
    (select.iter()).any(|item| item.alias.is_some_and(|alias| same_name(alias, *name)))
}
