//! A row query's windows inside expressions, which the planner computes only as whole SELECT
//! items, lifted out as if written so: each window an item of a query nested in it, which
//! runs as a step that writes a table ([`super::Nesting::Table`]), and the expressions over
//! them computed as its reader reads them. A pure rewrite of the syntax tree, which
//! [`super::unnest`] applies after [`super::split`], whose row query over a grouped query's
//! groups this lifts in turn. A query of another shape, or whose columns cannot all be named,
//! is left as written, which the planner refuses.

use super::inline::{grouped, has_window};
use super::split::{column, is_alias, nest};
use super::walk::children_mut;
use super::{Expr, Name, Names, SelectItem, Stem, Written};

/// `query`'s windows, named `#w0`, `#w1`... in `names`, and each column its expressions read,
/// nested in the query that computes its SELECT list and ORDER BY, which read them by name.
/// `None` where no window stands inside an expression, which the planner computes as written.
pub(super) fn lift<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
    let selected = |expr: &Expr<'_>| query.select.iter().any(|item| item.expr == *expr);
    let in_select = query.select.iter().any(|item| window_inside(&item.expr));
    let in_order =
        (query.order_by.iter()).any(|item| has_window(&item.expr) && !selected(&item.expr));
    if !(in_select || in_order) || grouped(query) {
        return None;
    }
    // An unnamed item's name is DuckDB's for what it computes, which its lifted form's is not.
    let unnamed = |item: &SelectItem<'_>| has_window(&item.expr) && item.alias.is_none();
    let star = |item: &SelectItem<'_>| item.expr.is_star();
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
    Some(nest(query.clone(), inner, outer, order))
}

/// Whether `expr` computes with a window's value.
pub(super) fn window_inside(expr: &Expr<'_>) -> bool {
    has_window(expr) && !matches!(expr, Expr::Window(_))
}

/// `expr` over `inner`: each window and column it reads an item of `inner`, read by name.
/// Identical windows share one item.
fn lift_reads<'a>(
    expr: &mut Expr<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<()> {
    let name = match expr {
        Expr::Name(Name::Bare(name)) | Expr::Name(Name::Column { column: name, .. }) => *name,
        Expr::Window(_) => {
            let lifted = inner.iter().filter(|item| has_window(&item.expr)).count();
            names.made_up(Stem::Window, lifted)
        }
        _ => {
            return (children_mut(expr).into_iter())
                .try_for_each(|part| lift_reads(part, inner, names))
        }
    };
    *expr = Expr::Name(Name::Bare(column(expr, name, inner)?));
    Some(())
}
