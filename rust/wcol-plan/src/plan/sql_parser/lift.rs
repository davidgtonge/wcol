//! A row query's windows inside expressions, which the planner computes only as whole SELECT
//! items, lifted out as if written so: each window an item of a query nested in it, which
//! runs as a step that writes a table ([`super::Nesting::Table`]), and the expressions over
//! them computed as its reader reads them. A pure rewrite of the syntax tree as the parser
//! closes the query, after [`super::split`], whose row query over a grouped query's groups
//! this lifts in turn. A query of another shape, or whose columns cannot all be named, is
//! left as written, which the planner refuses.

use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::split::{is_alias, nest, Parts};
use super::walk::children_mut;
use super::{Expr, Ident, Names, PResult, SelectItem, Written};

/// `query`, its windows lifted out of its expressions, each named `#w0`, `#w1`... in `names`;
/// `close` numbers the query it nests.
pub(super) fn lift<'a>(
    query: Written<'a>,
    names: &'a Names,
    mut close: impl FnMut() -> PResult<usize>,
) -> PResult<Written<'a>> {
    match lift_windows(&query, names) {
        Some(parts) => nest(query, parts, &mut close),
        None => Ok(query),
    }
}

/// `query`'s windows and each column its expressions read, and the query over them that
/// computes its SELECT list and ORDER BY, which read them by name. `None` where no window
/// stands inside an expression, which the planner computes as written.
fn lift_windows<'a>(query: &Written<'a>, names: &'a Names) -> Option<Parts<'a>> {
    let inside = |expr: &Expr<'_>| has_window(expr) && !matches!(expr, Expr::Window(_));
    let selected = |expr: &Expr<'_>| query.select.iter().any(|item| item.expr == *expr);
    let in_select = query.select.iter().any(|item| inside(&item.expr));
    let in_order =
        (query.order_by.iter()).any(|item| has_window(&item.expr) && !selected(&item.expr));
    if !(in_select || in_order) || grouped(query) {
        return None;
    }
    // An unnamed item's name is DuckDB's for what it computes, which its lifted form's is not.
    let unnamed = |item: &SelectItem<'_>| has_window(&item.expr) && item.alias.is_none();
    let star = |item: &SelectItem<'_>| item.expr == Expr::Star;
    if query.select.iter().any(|item| unnamed(item) || star(item)) {
        return None;
    }
    let mut inner = Vec::new();
    let mut outer = query.select.clone();
    for item in &mut outer {
        lift_reads(&mut item.expr, &mut inner, names)?;
    }
    let mut order = query.order_by.clone();
    for item in (order.iter_mut()).filter(|item| !is_alias(&item.expr, &query.select)) {
        lift_reads(&mut item.expr, &mut inner, names)?;
    }
    Some(Parts {
        inner,
        outer,
        order,
    })
}

/// `expr` over `inner`: each window and column it reads an item of `inner`, read by name.
fn lift_reads<'a>(
    expr: &mut Expr<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<()> {
    let name = match expr {
        Expr::Ident(name) | Expr::Qualified { column: name, .. } => *name,
        Expr::Window(_) => {
            let lifted = inner.iter().filter(|item| has_window(&item.expr)).count();
            names.add(format!("#w{lifted}"))
        }
        _ => {
            return (children_mut(expr).into_iter())
                .try_for_each(|part| lift_reads(part, inner, names))
        }
    };
    *expr = Expr::Ident(column(expr, name, inner)?);
    Some(())
}

/// The name of the item of `inner` that is `expr`, added as `name` if none is: `None` where
/// another item has that name. Identical windows share one item.
fn column<'a>(
    expr: &Expr<'a>,
    name: Ident<'a>,
    inner: &mut Vec<SelectItem<'a>>,
) -> Option<Ident<'a>> {
    if let Some(item) = inner.iter().find(|item| item.expr == *expr) {
        return item.alias;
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
