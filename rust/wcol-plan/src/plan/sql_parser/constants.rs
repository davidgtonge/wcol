//! Constants beside aggregates, `SELECT 'mobile' AS segment, COUNT(*) FROM hits`: literals, and
//! value subqueries, which are one value for all of a query's rows. A pure rewrite of the syntax
//! tree, which [`super::unnest`] applies once queries are fused by their keys.

use super::fuse::names_key;
use super::inline::grouped;
use super::plan::output_name;
use super::split::{is_alias, lift_groups, nest};
use super::walk::nested_mut;
use super::{Expr, Names, SelectItem, Written};

/// `query`, and each query in it, with its constants as it can compute them. Beside keys each is
/// one more, which makes no other groups. Without a key there is one group even of no rows,
/// which a constant key would lose: a row query selects the constants beside that group, which
/// runs as a step that writes a table ([`super::Nesting::Table`]).
pub(super) fn constants_apart<'a>(query: &mut Written<'a>, names: &'a Names) {
    for (_, nested) in nested_mut(query) {
        constants_apart(nested, names);
    }
    if let Some(apart) = apart(query, names) {
        *query = apart;
    }
}

fn apart<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
    let constant = |item: &SelectItem<'a>| {
        matches!(
            item.expr,
            Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Subquery(_)
        )
    };
    if query.distinct || !grouped(query) || !query.select.iter().any(constant) {
        return None;
    }
    let mut query = query.clone();
    if !query.group_by.is_empty() {
        let keyed = |at: &i64, item: &SelectItem<'a>| {
            let named = |alias| names_key(&query.group_by, alias);
            query.group_by.contains(&Expr::Int(*at)) || item.alias.is_some_and(named)
        };
        let keys: Vec<_> = (1i64..)
            .zip(&query.select)
            .filter(|(at, item)| constant(item) && !keyed(at, item))
            .map(|(at, _)| Expr::Int(at))
            .collect();
        query.group_by.extend(keys);
        return Some(query);
    }
    let mut select = query.select.clone();
    let mut order = query.order_by.clone();
    let mut aggregates = Vec::new();
    for item in (order.iter_mut()).filter(|item| !is_alias(&item.expr, &select)) {
        lift_groups(&mut item.expr, &mut aggregates, names)?;
    }
    for item in select.iter_mut().filter(|item| !constant(item)) {
        let name = || names.add(output_name(&item.expr));
        item.alias = Some(item.alias.unwrap_or_else(name));
        lift_groups(&mut item.expr, &mut aggregates, names)?;
    }
    // `SELECT 'x' FROM t HAVING COUNT(*) > 1` leaves nothing to select from the group.
    (!aggregates.is_empty()).then(|| nest(query, aggregates, select, order))
}
