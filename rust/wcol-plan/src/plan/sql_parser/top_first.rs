//! The groups that a LIMIT keeps, found before what names them is read. Of `SELECT c.id, c.name,
//! SUM(o.spent) AS s FROM customers c JOIN (each customer's orders, summed) o ON c.id = o.customer
//! GROUP BY c.id, c.name ORDER BY s DESC LIMIT 20`, a step finds the 20 ids by the ids alone, and
//! the names of 20 customers are then read.
//!
//! An id of one joined row has one group, whose aggregates are those of the id alone. An id of more
//! rows may have a group for each name, which the step cannot tell apart, and no footer says that
//! there is none. So the step counts each id's rows, and the query keeps every row of such an id
//! beside those of the first 20 of the others: no other group can be among the first 20. A pure
//! rewrite of the syntax tree, of a query whose groups [`super::group_first`] has made.

use super::fuse::conjunction;
use super::group_first::reads_beside_aggregates;
use super::implied::key_column;
use super::nest_join::{reads_only, tables_of};
use super::order_joins::{Leaf, Link};
use super::over_groups::{ungrouped_ordinals, Groups};
use super::{
    AggFn, Cte, Expr, KeyKind, Names, OrderItem, SelectItem, Source, Stem, Subquery, Written,
};
use wcol_exec::program::types::KeyOrder;
use wcol_predicate::CmpOp;

/// The most ids to find first. Each row of the tables that name them is tested for the ids found, of
/// which more than a 50th of the rows cost more than they spare: this many of the fewest rows that
/// groups are made for ahead of a join.
const MOST_IDS: u64 = 2_000;

/// The rows that `query` has to order to give its own.
fn cut(query: &Written<'_>) -> Option<u64> {
    query.limit?.checked_add(query.offset.unwrap_or(0))
}

/// Whether to read the names of `query`'s groups after the groups are found, those of the `leaves`
/// that are `named`, which `links` join: where
/// - for all the footers tell, each of those tables may have one row for an id, as more would give
///   most ids several;
/// - a name is a text, as numbers cost less to read than it does to find the groups first;
/// - the query orders them, as groups in no order are cheap to cut, and keeps few ([`MOST_IDS`]).
pub(super) fn pays<'a>(
    query: &Written<'a>,
    leaves: &[Leaf<'a, '_>],
    named: &[bool],
    links: &[&Link<'a>],
) -> bool {
    let named = || (leaves.iter().enumerate()).filter(|(at, _)| named[*at]);
    let has_ids = |(at, leaf): (usize, &Leaf<'a, '_>)| {
        let own = |link: &&Link<'a>| key_column(link.from(at)?.1, leaf)?.1;
        (links.iter().filter_map(own)).any(|values| values >= leaf.rows)
    };
    let is_text = |key: &Expr<'a>| {
        let mut own = named().filter(|(_, leaf)| reads_only(key, &leaf.names));
        own.any(|(_, leaf)| matches!(key_column(key, leaf), Some((KeyKind::Text, _))))
    };
    !query.order_by.is_empty()
        && cut(query).is_some_and(|rows| rows <= MOST_IDS)
        && named().all(has_ids)
        && ungrouped_ordinals(query).iter().any(is_text)
}

/// `query`, which groups an INNER JOIN's rows by `key` and by others, its right side nested, reading
/// of the ids with one row only those that its LIMIT keeps. `None` where a HAVING drops groups, or
/// its order reads what else it groups by, or leaves a tie that `key` does not break: the result's
/// columns break one in turn, and `key` has to be the first of them that the order does not read. It
/// is then one that the query groups by, as it is read beside aggregates.
pub(super) fn top_first<'a>(
    query: &Written<'a>,
    key: &Expr<'a>,
    names: &'a Names,
) -> Option<Written<'a>> {
    let rows = cut(query)?;
    let order = order_of_groups(query, key, names)?;
    let is_ordered = |expr: &Expr<'a>| order.iter().any(|item| item.expr == *expr);
    let mut shown = query.select.iter().map(|item| &item.expr);
    let is_total = is_ordered(key) || shown.find(|expr| !is_ordered(expr)) == Some(key);
    if !is_total || query.having.is_some() {
        return None;
    }

    let mut query = query.clone();
    let [side, top] = [(); 2].map(|()| names.fresh(Stem::Table));
    let Source::Join(join) = &mut query.from.source else {
        return None;
    };
    let nested = std::mem::replace(&mut join.right.source, Source::Named(side));
    let Source::Nested { query: grouped, .. } = nested else {
        return None;
    };
    let mut columns = Vec::new();
    let mut column = |expr: Expr<'a>| {
        let alias = names.fresh(Stem::Group);
        columns.push(SelectItem {
            expr,
            alias: Some(alias),
        });
        Expr::Qualified {
            table: top,
            column: alias,
        }
    };
    let id = column(key.clone());
    let by_id = OrderItem {
        expr: id.clone(),
        order: KeyOrder::ASCENDING,
    };
    let by_group = order.into_iter().map(|item| OrderItem {
        expr: column(item.expr),
        ..item
    });
    let order = by_group.chain([by_id]).collect();
    let count = column(Expr::aggregate(AggFn::Count, Expr::Star));
    let ids = |op| Written {
        where_: Some(Expr::compare(op, count.clone(), Expr::Int(1))),
        ..Written::plain(vec![id.clone()], Source::Named(top))
    };
    let first = Written {
        order_by: order,
        limit: Some(rows),
        ..ids(CmpOp::Eq)
    };
    let [first, repeated] = [first, ids(CmpOp::Gt)].map(|ids| {
        Box::new(Expr::InQuery {
            left: Box::new(key.clone()),
            query: Subquery::made(ids),
            negated: false,
        })
    });
    let groups = Written {
        select: columns,
        where_: query.where_.clone(),
        group_by: vec![key.clone()],
        ..Written::plain(Vec::new(), query.from.source.clone())
    };
    let made = [(side, *grouped), (top, groups)].map(|(name, query)| Cte {
        id: 0,
        name,
        columns: Vec::new(),
        query,
    });
    query.from.with.extend(made);
    let tests = query.where_.take().into_iter();
    query.where_ = conjunction(tests.chain([Expr::Or(first, repeated)]).collect());
    Some(query)
}

/// `query`'s ORDER BY, each name and ordinal in it as what it stands for: `None` where one reads
/// more of a group than `key` and its aggregates.
fn order_of_groups<'a>(
    query: &Written<'a>,
    key: &Expr<'a>,
    names: &'a Names,
) -> Option<Vec<OrderItem<'a>>> {
    let tables = tables_of(&query.from.source, None);
    let groups = Groups::of(query, names)?;
    let ordered = |item: &OrderItem<'a>| {
        let expr = match item.expr {
            Expr::Int(at) => {
                let at = usize::try_from(at).ok()?.checked_sub(1)?;
                query.select.get(at)?.expr.clone()
            }
            _ => groups.spelled_out(item.expr.clone()),
        };
        let is_of_key = expr == *key || !reads_beside_aggregates(&expr, &tables);
        is_of_key.then_some(OrderItem { expr, ..*item })
    };
    query.order_by.iter().map(ordered).collect()
}

// No other host takes the step.
#[cfg(all(test, feature = "native"))]
mod tests;
