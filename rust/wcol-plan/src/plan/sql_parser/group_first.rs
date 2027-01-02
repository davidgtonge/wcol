//! Groups made before a join. Of `SELECT c.name, SUM(o.price) FROM orders o JOIN customers c ON
//! o.customer = c.id GROUP BY c.name`, each customer's orders are summed by `o.customer` alone, and
//! the sums are then joined, and summed by name: what goes to the join and has its name looked at is
//! a row a customer, not one an order. That holds however often an id or a name comes, as each row
//! of `customers` meets a sum where it met the rows of it. A pure rewrite of the syntax tree, while
//! [`super::order_joins`] has what the footers tell of the tables.

use super::fuse::{conjunction, conjuncts};
use super::implied::key_column;
use super::inline::has_window;
use super::keys_within::beside;
use super::nest_join::{named, nests_reader, reads_only, tables, tables_of};
use super::order_joins::{JoinGraph, Leaf};
use super::top_first::{self, top_first};
use super::unnest::{derived, keep_names};
use super::walk::{children, visit_mut};
use super::{
    AggFn, Expr, ExtraSteps, Ident, Join, JoinKind, Joined, Names, SelectItem, Source, Stem,
    Written,
};
use wcol_predicate::CmpOp;

/// The rows that a key has to have on average in its table for them to be grouped first. Rows of
/// fewer would be grouped twice for little.
const ROWS_A_KEY: f64 = 4.0;

/// `query`, where groups may be made before its join, as the INNER JOIN of the same tables: what its
/// two sides have of each other is read of that as of any.
pub(super) fn as_inner<'a>(query: &Written<'a>) -> Option<Written<'a>> {
    let Source::Join(join) = &query.from.source else {
        return None;
    };
    // A row that a LEFT JOIN pads is not one of its right side's, for a WHERE to test there.
    let is_open = match join.kind {
        JoinKind::Inner => true,
        JoinKind::Left => query.where_.is_none(),
        JoinKind::Full | JoinKind::Semi | JoinKind::Anti => false,
    };
    let of = tables_of(&query.from.source, None);
    let is_plain = query.qualify.is_none() && query.sets.is_empty() && !query.group_by.is_empty();
    let reads_apart = |expr: &Expr<'a>| has_window(expr) || nests_reader(expr, &of);
    if !is_open || !is_plain || named_by(query).any(reads_apart) {
        return None;
    }
    let mut inner = query.clone();
    if let Source::Join(join) = &mut inner.from.source {
        join.kind = JoinKind::Inner;
    }
    Some(inner)
}

/// What `query` has of its groups: its keys, and the clauses that read them and its aggregates.
fn named_by<'q, 'a>(query: &'q Written<'a>) -> impl Iterator<Item = &'q Expr<'a>> {
    (query.select.iter().map(|item| &item.expr))
        .chain(&query.group_by)
        .chain(&query.having)
        .chain(query.order_by.iter().map(|item| &item.expr))
}

/// `query`, whose join `joins` is as an INNER JOIN's ([`as_inner`]), with the rows of the tables
/// that only its aggregates read grouped before it, by the one column that equates them with the
/// others. `None` where there is no such column, or an aggregate that groups' own do not add up to;
/// where a test drops rows of the others, which the groups would be made for too; or where that
/// spares the join less than the step that makes the groups is worth.
pub(super) fn group_first<'a>(
    query: &Written<'a>,
    joins: JoinGraph<'a, '_>,
    steps: ExtraSteps,
    names: &'a Names,
) -> Option<Written<'a>> {
    let Source::Join(join) = &query.from.source else {
        return None;
    };
    let pads = join.kind == JoinKind::Left;
    let JoinGraph {
        leaves,
        links,
        equated: _,
        rest,
    } = joins;
    let left = tables(&join.left);
    let is_named = |leaf: &Leaf<'a, '_>| match pads {
        true => leaf.names.iter().all(|name| named(*name, &left)),
        false => named_by(query).any(|expr| reads_beside_aggregates(expr, &leaf.names)),
    };
    let is_named: Vec<bool> = leaves.iter().map(is_named).collect();

    let (across, within): (Vec<_>, Vec<_>) =
        (links.into_iter()).partition(|link| is_named[link.leaves[0]] != is_named[link.leaves[1]]);
    let [link] = &across[..] else {
        return None;
    };
    let from = link.leaves.into_iter().find(|&at| is_named[at])?;
    let (to, key, by) = link.from(from)?;
    let values = key_column(by, &leaves[to])?.1?;
    let worth = steps.graph_rows as f64;
    // Fewer rows than that are looked up by the others' scans, which is no join to spare.
    let is_joined = pads || leaves[from].rows >= worth;
    if !is_joined || leaves[to].kept < worth || leaves[to].rows < ROWS_A_KEY * values {
        return None;
    }

    let links: Vec<_> = across.iter().chain(&within).collect();
    let find_top =
        (steps.find_top).filter(|_| !pads && top_first::pays(query, &leaves, &is_named, &links));
    let (named, grouped): (Vec<_>, Vec<_>) =
        (leaves.into_iter().zip(&is_named)).partition(|(_, is_named)| **is_named);
    let of: Vec<_> = (grouped.iter())
        .flat_map(|(leaf, _)| leaf.names.iter().copied())
        .collect();
    // A test of a LEFT JOIN's left side alone pads the rows that it drops.
    let asks_left = |test: &Expr<'a>| reads_only(test, &left);
    let pads_more =
        pads && (join.on.iter().cloned().flat_map(conjuncts)).any(|test| asks_left(&test));
    let are_read = named_by(query).any(|expr| reads_beside_aggregates(expr, &of));
    if pads_more || are_read || !rest.iter().all(|test| reads_only(test, &of)) {
        return None;
    }
    let all = |leaves: Vec<(Leaf<'a, '_>, &bool)>| {
        (leaves.into_iter().map(|(leaf, _)| leaf.joined)).reduce(beside)
    };
    let (named_on, grouped_on): (Vec<_>, Vec<_>) =
        (within.into_iter()).partition(|link| is_named[link.leaves[0]]);
    let [named_on, mut grouped_on] =
        [named_on, grouped_on].map(|links| links.into_iter().map(|link| link.on).collect());
    Vec::extend(&mut grouped_on, rest);

    let mut made = Made {
        name: names.fresh(Stem::Side),
        of,
        pads,
        columns: Vec::new(),
        names,
    };
    let mut joined = query.clone();
    keep_names(&mut joined.select, names);
    let clauses = (joined.select.iter_mut().map(|item| &mut item.expr))
        .chain(&mut joined.having)
        .chain(joined.order_by.iter_mut().map(|item| &mut item.expr));
    for clause in clauses {
        made.read(clause)?;
    }
    let on = Expr::compare(CmpOp::Eq, key.clone(), made.column(by.clone()));
    let side = made.name;
    let grouped = all(grouped)?;
    let groups = Written {
        select: made.columns,
        alias: grouped.alias,
        where_: conjunction(grouped_on),
        group_by: vec![by.clone()],
        ..Written::plain(Vec::new(), grouped.source)
    };
    // A LEFT JOIN's left side has its own ONs.
    let (left, where_) = match pads {
        true => (join.left.clone(), None),
        false => (all(named)?, conjunction(named_on)),
    };
    joined.where_ = where_;
    joined.from.source = Source::Join(Box::new(Join {
        kind: join.kind,
        left,
        right: Joined {
            source: derived(groups),
            alias: Some(side),
        },
        on: Some(on),
        using: Vec::new(),
        swapped: join.swapped,
        looked_up: false,
    }));
    let first = find_top.and_then(|_| top_first(&joined, key, names));
    Some(first.unwrap_or(joined))
}

/// The `func` of all the rows of some groups, from `of_each`, that of each group's: `None` where
/// that does not tell it.
pub(super) fn added_up<'a>(func: AggFn, of_each: Expr<'a>) -> Option<Expr<'a>> {
    Some(match func {
        // A sum of integers is of a wider type than a count.
        AggFn::Count => Expr::cast(Expr::aggregate(AggFn::Sum, of_each), "BIGINT"),
        AggFn::Sum | AggFn::Min | AggFn::Max => Expr::aggregate(func, of_each),
        _ => return None,
    })
}

/// Whether `expr` reads a column of `tables` other than for an aggregate.
pub(super) fn reads_beside_aggregates(expr: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    match expr {
        Expr::Agg { .. } => false,
        Expr::Qualified { table, .. } => named(*table, tables),
        expr => (children(expr).into_iter()).any(|part| reads_beside_aggregates(part, tables)),
    }
}

/// The groups made first, as the query nested in the join reads them.
struct Made<'a> {
    name: Ident<'a>,
    /// The tables they are of.
    of: Vec<Ident<'a>>,
    /// Whether the join has rows of none of them, NULL in each column.
    pads: bool,
    columns: Vec<SelectItem<'a>>,
    names: &'a Names,
}

impl<'a> Made<'a> {
    /// `expr`, each of its aggregates as one of the groups': `None` where one is not.
    fn read(&mut self, expr: &mut Expr<'a>) -> Option<()> {
        let mut are_all = true;
        visit_mut(expr, &mut |expr| {
            if let Expr::Agg { .. } = expr {
                match self.aggregate(expr) {
                    Some(over) => *expr = over,
                    None => are_all = false,
                }
                return false;
            }
            true
        });
        are_all.then_some(())
    }

    /// What `aggregate` is over the groups' own.
    fn aggregate(&mut self, aggregate: &Expr<'a>) -> Option<Expr<'a>> {
        let Expr::Agg {
            func,
            distinct: false,
            arg,
        } = aggregate
        else {
            return None;
        };
        // Of a padded row an expression may be anything, and a column is NULL.
        let is_of_rows = !self.pads || matches!(**arg, Expr::Qualified { .. });
        if !is_of_rows || !reads_only(arg, &self.of) {
            return None;
        }
        let column = self.column(aggregate.clone());
        let counts = self.pads && matches!(func, AggFn::Count);
        added_up(
            *func,
            match counts {
                true => Expr::call("coalesce", [column, Expr::Int(0)]),
                false => column,
            },
        )
    }

    /// The groups' column that is `expr`.
    fn column(&mut self, expr: Expr<'a>) -> Expr<'a> {
        let found = self.columns.iter().find(|column| column.expr == expr);
        let column = found.and_then(|column| column.alias).unwrap_or_else(|| {
            let alias = self.names.fresh(Stem::Group);
            self.columns.push(SelectItem {
                expr,
                alias: Some(alias),
            });
            alias
        });
        Expr::Qualified {
            table: self.name,
            column,
        }
    }
}

#[cfg(test)]
mod tests;
