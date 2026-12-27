//! Constants beside a grouped query's keys, `SELECT 'mobile' AS segment, g, COUNT(*) ... GROUP BY g`:
//! literals, and value subqueries, which are one value for all of a query's rows. A pure rewrite of
//! the syntax tree, which [`super::unnest`] applies once queries are fused by their keys. Beside
//! aggregates alone, a constant is selected apart from their one group ([`super::over_groups`]).

use super::fuse::names_key;
use super::plan::expr_to_literal;
use super::walk::nested_mut;
use super::{fold, Expr, SelectItem, Written};

/// Whether `expr` is a literal, a negative number's and a DATE's too, or a value subquery.
pub(super) fn constant(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Subquery(_)
    ) || expr_to_literal(expr).is_some()
        || fold::date(expr).is_some()
}

/// `query`, and each query in it, with each constant beside its keys one key more, by its place in
/// the SELECT list, which makes no other groups; but for one that is a key already.
pub(super) fn constant_keys(query: &mut Written<'_>) {
    for (_, nested) in nested_mut(query) {
        constant_keys(nested);
    }
    if query.distinct || query.group_by.is_empty() {
        return;
    }
    let keyed = |at: &i64, item: &SelectItem<'_>| {
        let named = |alias| names_key(&query.group_by, alias);
        query.group_by.contains(&Expr::Int(*at)) || item.alias.is_some_and(named)
    };
    let keys: Vec<_> = (1i64..)
        .zip(&query.select)
        .filter(|(at, item)| constant(&item.expr) && !keyed(at, item))
        .map(|(at, _)| Expr::Int(at))
        .collect();
    query.group_by.extend(keys);
}
