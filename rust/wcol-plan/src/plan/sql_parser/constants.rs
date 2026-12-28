//! Constants beside a grouped query's keys, `SELECT 'mobile' AS segment, g, COUNT(*) ... GROUP BY g`:
//! literals, and value subqueries, which are one value for all of a query's rows. A pure rewrite of
//! the syntax tree, which [`super::unnest`] applies once queries are fused by their keys. Beside
//! aggregates alone, a constant is selected apart from their one group ([`super::over_groups`]).

use super::walk::nested_mut;
use super::{fold, Expr, Written};

/// Whether `expr` is a literal, a negative number's, a DATE's or TIMESTAMP's and NULL too, or a
/// value subquery. A NULL cast to a type is computed of no groups, so but as a key of theirs it
/// would take a graph of its own to select.
pub(super) fn constant(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Subquery(_)
    ) || expr.is_null_literal()
        || fold::is_constant(expr)
        || matches!(expr, Expr::Cast { .. } if matches!(fold::operand(expr.clone()), Expr::Int(_)))
}

/// `query`, and each query in it, with each constant beside its keys one key more, by its place in
/// the SELECT list, which makes no other groups; but for one whose place is a key already. One
/// whose alias is a key's name gains its place too: only the table says whether that name is a
/// column of its own, and the planner takes a key given twice once.
pub(super) fn constant_keys(query: &mut Written<'_>) {
    for (_, nested) in nested_mut(query) {
        constant_keys(nested);
    }
    if query.distinct || query.group_by.is_empty() {
        return;
    }
    let keys: Vec<_> = (1i64..)
        .zip(&query.select)
        .filter(|(_, item)| constant(&item.expr))
        .map(|(at, _)| Expr::Int(at))
        .filter(|key| !query.group_by.contains(key))
        .collect();
    query.group_by.extend(keys);
}
