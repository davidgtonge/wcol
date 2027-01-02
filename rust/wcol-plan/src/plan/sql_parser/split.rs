//! A grouped query's windows, which the planner cannot run where they stand, split from its
//! groups as if they had been written so: the windows read the groups from the grouped query
//! nested in their own, which runs as a step that writes a table ([`super::Nesting::Table`]).
//! A pure rewrite of the syntax tree, which [`super::unnest`] applies. A query of another
//! shape, or whose columns cannot all be named, is left as written, which the planner refuses.

use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::unnest::derived;
use super::walk::children_mut;
use super::{Expr, Ident, Name, Names, OrderItem, Query, Scope, SelectItem, Stem, Written};

/// `query`'s groups, each item without a window and each value a window reads, nested in the row
/// query that computes its windows, which read them by name: `#g0`, `#g1`... in `names` for each
/// column it adds.
pub(super) fn split<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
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
    Some(nest(query.clone(), inner, outer, order))
}

/// `query` selecting `outer`, by `order`, from a query of `inner` nested in it, which takes its
/// FROM, WHERE, GROUP BY and HAVING; its WITH, DISTINCT and LIMIT stay, its WITH for both to read.
pub(super) fn nest<'a>(
    query: Written<'a>,
    inner: Vec<SelectItem<'a>>,
    outer: Vec<SelectItem<'a>>,
    order: Vec<OrderItem<'a>>,
) -> Written<'a> {
    let Scope { with, source } = query.from;
    let inner = Query {
        distinct: false,
        select: inner,
        from: Scope {
            with: Vec::new(),
            source,
        },
        alias: query.alias,
        where_: query.where_,
        group_by: query.group_by,
        sets: query.sets,
        having: query.having,
        qualify: None,
        order_by: Vec::new(),
        offset: None,
        limit: None,
    };
    let source = derived(inner);
    Query {
        distinct: query.distinct,
        select: outer,
        from: Scope { with, source },
        alias: query.alias,
        where_: None,
        group_by: Vec::new(),
        sets: Vec::new(),
        having: None,
        qualify: None,
        order_by: order,
        offset: query.offset,
        limit: query.limit,
    }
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
            let hidden = |item: &&SelectItem<'_>| {
                item.alias
                    .is_some_and(|a| a.0.starts_with(Stem::Group.text()))
            };
            let name = names.made_up(Stem::Group, inner.iter().filter(hidden).count());
            *expr = Expr::Name(Name::Bare(column(expr, name, inner)?));
            Some(())
        }
    }
}

/// The name of the item of `inner` that is `expr`, added as `name` if none is: `None` where that
/// item has no name, or another has `name`.
pub(super) fn column<'a>(
    expr: &Expr<'a>,
    name: Ident<'a>,
    inner: &mut Vec<SelectItem<'a>>,
) -> Option<Ident<'a>> {
    if let Some(item) = inner.iter().find(|item| item.expr == *expr) {
        return item.name();
    }
    if (inner.iter()).any(|item| item.alias.is_some_and(|alias| same_name(alias, name))) {
        return None;
    }
    inner.push(SelectItem {
        expr: expr.clone(),
        alias: Some(name),
    });
    Some(name)
}

/// Whether `expr` names one of `select`'s aliases, which an ORDER BY reads first.
pub(super) fn is_alias(expr: &Expr<'_>, select: &[SelectItem<'_>]) -> bool {
    let Expr::Name(Name::Bare(name)) = expr else {
        return false;
    };
    (select.iter()).any(|item| item.alias.is_some_and(|alias| same_name(alias, *name)))
}
