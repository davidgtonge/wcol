//! A grouped query's windows, which the planner cannot run where they stand, split from its
//! groups as if they had been written so: the windows read the groups from the grouped query
//! nested in their own, which runs as a step that writes a table ([`super::Nesting::Table`]).
//! A pure rewrite of the syntax tree as the parser closes the query, so that the query it
//! nests takes the next id, before its reader's. A query of another shape, or whose columns
//! cannot all be named, is left as written, which the planner refuses.

use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::walk::children_mut;
use super::{Expr, Ident, Names, OrderItem, PResult, Query, Scope, SelectItem, Source, Written};

/// The nested query's SELECT list, and its reader's, with its reader's ORDER BY.
pub(super) struct Parts<'a> {
    pub(super) inner: Vec<SelectItem<'a>>,
    pub(super) outer: Vec<SelectItem<'a>>,
    pub(super) order: Vec<OrderItem<'a>>,
}

/// `query`, its groups split from its windows, each column it adds named `#g0`, `#g1`... in
/// `names`; `close` numbers the query it nests.
pub(super) fn split<'a>(
    query: Written<'a>,
    names: &'a Names,
    mut close: impl FnMut() -> PResult<usize>,
) -> PResult<Written<'a>> {
    match split_groups(&query, names) {
        Some(parts) => nest(query, parts, &mut close),
        None => Ok(query),
    }
}

/// `query`'s groups, each item without a window and each value a window reads, and the row
/// query over them that computes its windows, which read them by name.
fn split_groups<'a>(query: &Written<'a>, names: &'a Names) -> Option<Parts<'a>> {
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
    let mut outer = query.select.clone();
    for item in &mut outer {
        // An unnamed window's name is DuckDB's for it, which its column's is not. An
        // expression over a window is lifted from the row query in turn ([`super::lift`]).
        if has_window(&item.expr) && item.alias.is_none() {
            return None;
        }
        lift_groups(&mut item.expr, &mut inner, names)?;
    }
    let mut order = query.order_by.clone();
    for item in (order.iter_mut()).filter(|item| !is_alias(&item.expr, &query.select)) {
        lift_groups(&mut item.expr, &mut inner, names)?;
    }
    Some(Parts {
        inner,
        outer,
        order,
    })
}

/// `query` reading `parts.inner` as a query nested in it, which takes its FROM, WHERE,
/// GROUP BY and HAVING; its WITH, DISTINCT, ORDER BY and LIMIT stay, its WITH for both to read.
pub(super) fn nest<'a>(
    query: Written<'a>,
    parts: Parts<'a>,
    close: &mut impl FnMut() -> PResult<usize>,
) -> PResult<Written<'a>> {
    let Scope { with, source } = query.from;
    let inner = Query {
        distinct: false,
        select: parts.inner,
        from: Scope {
            with: Vec::new(),
            source,
        },
        alias: query.alias,
        where_: query.where_,
        group_by: query.group_by,
        having: query.having,
        order_by: Vec::new(),
        offset: None,
        limit: None,
    };
    let source = Source::Nested {
        id: close()?,
        query: Box::new(inner),
        columns: Vec::new(),
    };
    Ok(Query {
        distinct: query.distinct,
        select: parts.outer,
        from: Scope { with, source },
        alias: query.alias,
        where_: None,
        group_by: Vec::new(),
        having: None,
        order_by: parts.order,
        offset: query.offset,
        limit: query.limit,
    })
}

/// `expr` over groups, a column of `inner` read by name unless a literal; a window's
/// arguments, keys and order each so, and each part of an expression that holds a window.
fn lift_groups<'a>(
    expr: &mut Expr<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<()> {
    match expr {
        Expr::Star | Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Null => Some(()),
        Expr::Window(window) => {
            let window = &mut **window;
            let args = match &mut window.function {
                Expr::Agg { arg, .. } => vec![&mut **arg],
                Expr::Call { args, .. } => args.iter_mut().collect(),
                _ => Vec::new(),
            };
            (args.into_iter())
                .chain(&mut window.partition)
                .chain(window.order.iter_mut().map(|item| &mut item.expr))
                .try_for_each(|part| lift_groups(part, inner, names))
        }
        _ if has_window(expr) => {
            (children_mut(expr).into_iter()).try_for_each(|part| lift_groups(part, inner, names))
        }
        _ => {
            *expr = Expr::Ident(column(expr, inner, names)?);
            Some(())
        }
    }
}

/// The name of the item of `inner` that is `expr`, added under the next hidden name if none is.
fn column<'a>(
    expr: &Expr<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<Ident<'a>> {
    if let Some(item) = inner.iter().find(|item| item.expr == *expr) {
        return name(item);
    }
    let hidden = |item: &&SelectItem<'_>| item.alias.is_some_and(|alias| alias.0.starts_with("#g"));
    let alias = names.add(format!("#g{}", inner.iter().filter(hidden).count()));
    inner.push(SelectItem {
        expr: expr.clone(),
        alias: Some(alias),
    });
    Some(alias)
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
pub(super) fn is_alias(expr: &Expr<'_>, select: &[SelectItem<'_>]) -> bool {
    let Expr::Ident(name) = expr else {
        return false;
    };
    (select.iter()).any(|item| item.alias.is_some_and(|alias| same_name(alias, *name)))
}
