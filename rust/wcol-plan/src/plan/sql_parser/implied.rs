//! Sets that joins imply. Of `big JOIN small ON big.k = small.k WHERE small.x = 1`, big's rows
//! match only where `big.k IN (SELECT small.k FROM small WHERE small.x = 1)`, and a scan that
//! tests that sends the join no others. The set runs as a step, as any other does, before its
//! reader is planned. The join still decides which rows match, so a set of more values than are
//! worth testing for is left out again ([`left_out`]): a wrong estimate costs the step alone.

use super::fuse::{conjunction, conjuncts};
use super::lower::same_name;
use super::nest_join::reads_only;
use super::order_joins::{is_plain, keeps, JoinGraph, Leaf, Link};
use super::walk::{children, exprs, exprs_mut, nested, nested_mut, visit_mut};
use super::{Expr, Ident, KeyKind, MostValues, Name, Source, Subquery, TableShape, Written};
use std::ops::Range;

/// The rows a set has to keep from the join for each row its steps read, beside what waiting for
/// those steps is worth, where its values lie close enough to be bits: a row sent to a join costs
/// about twice one read.
const SAVED_FOR_EACH_READ: f64 = 0.5;
/// The same of a set that can only be a list: one found to have more values than a list may
/// ([`ROWS_FOR_EACH_VALUE`]) was read for nothing.
const SAVED_BY_A_LIST: f64 = 4.0;
/// How many integers there may be from the least to the greatest of a table's keys for each of its
/// rows, for a set of them to be bits: then those take no more than the keys would, 64 bits each.
const NEAR: f64 = 64.0;
/// What keeping a row from the join is worth.
pub(super) const JOINED: f64 = 1.0;
/// What it is worth where the row would be grouped first, and its group then joined.
pub(super) const GROUPED: f64 = 4.0;
/// The rows that a set has to be tested on for each value it lists. A list is built by one thread,
/// at about 0.7 ms for 1,000 values, while the rows it spares are shared among them all.
const ROWS_FOR_EACH_VALUE: f64 = 50.0;
/// The part of a column's values past which testing for them drops too few rows to be worth it.
const MOST_OF_VALUES: f64 = 0.7;
/// The most sets one in another, each a step that waits for the last: a sale's supplier, by its
/// nation, by its region. It also bounds the paths tried through tables all joined to each other.
const MOST_NESTED: usize = 3;

/// A test of a leaf's rows for a set, the part of them it is taken to keep, the steps it takes, its
/// own and those of the sets in it, the rows they read, and how many it has to keep from the join for
/// each of those.
struct Set<'a> {
    test: Expr<'a>,
    keeps: f64,
    steps: u32,
    reads: f64,
    saves: f64,
}

/// The tests worth making of the rows of each leaf in `of` for the sets that `joins` imply, where
/// keeping a row out is `worth` so many rows sent to a join, and waiting for one more graph
/// `graph_rows`.
pub(super) fn implied<'a>(
    joins: &JoinGraph<'a, '_>,
    of: Range<usize>,
    worth: f64,
    graph_rows: u64,
) -> Vec<Expr<'a>> {
    let of_leaf = |at: usize| {
        let mut sets = sets(at, &[], joins);
        // The cheapest first: each after it can spare the join only the rows that those before keep.
        sets.sort_by(|a, b| a.reads.total_cmp(&b.reads));
        let mut rows = joins.leaves[at].kept;
        let pays = move |set: &Set<'_>| {
            let saved = worth * rows * (1.0 - set.keeps);
            let waited = graph_rows as f64 * f64::from(set.steps);
            let pays = saved >= waited.max(set.saves * set.reads);
            if pays {
                rows *= set.keeps;
            }
            pays
        };
        sets.into_iter().filter(pays).map(|set| set.test)
    };
    of.flat_map(of_leaf).collect()
}

/// The sets of the keys that leaf `at` is joined on to each leaf but those `before`, of that leaf's
/// rows that its own predicates and such sets of its own keep. None of a leaf that keeps them all,
/// or whose keys an IN may compare otherwise than the join does.
fn sets<'a>(at: usize, before: &[usize], joins: &JoinGraph<'a, '_>) -> Vec<Set<'a>> {
    if before.len() == MOST_NESTED {
        return Vec::new();
    }
    let leaves = &joins.leaves;
    let around = [before, &[at]].concat();
    let set = |link: &Link<'a>| -> Option<Set<'a>> {
        // A scan that looks its rows up keeps only those it finds.
        if link.looked_up && before.is_empty() {
            return None;
        }
        let (other, own, key) = link.from(at)?;
        let small = leaves.get(other).filter(|_| !around.contains(&other))?;
        let Source::Named(table) = small.joined.source else {
            return None;
        };
        let (kind, spread) = key_column(own, &leaves[at])?;
        let (key_kind, key_spread) = key_column(key, small)?;
        if kind != key_kind || kind == KeyKind::Other {
            return None;
        }
        let bound = |rows: f64, spread: Option<f64>| spread.map_or(rows, |spread| rows.min(spread));
        let keys = bound(small.rows, key_spread);
        let values = bound(leaves[at].rows, spread);
        // No wider spread than the small table's keys have are taken to be among those.
        let among = spread
            .zip(key_spread)
            .is_some_and(|(own, keys)| own <= keys);
        let values = if among { values.min(keys) } else { values };

        let mut tests: Vec<_> = (joins.rest.iter())
            .filter(|one| is_plain(one) && reads_only(one, &small.names))
            .cloned()
            .collect();
        let mut kept = small.rows * tests.iter().map(keeps).product::<f64>();
        let (mut steps, mut reads) = (1, small.rows);
        for set in sets(other, &around, joins) {
            kept *= set.keeps;
            steps += set.steps;
            reads += set.reads;
            tests.push(set.test);
        }
        let most = values * MOST_OF_VALUES;
        // A set in another spares rows of the table that the outermost is tested on.
        let repaid = leaves[around[0]].kept / ROWS_FOR_EACH_VALUE;
        let keys = kept.min(keys).max(1.0);
        if tests.is_empty() || keys > most {
            return None;
        }
        let is_near = key_spread.is_some_and(|spread| is_near(spread, small));
        let rows = Written {
            alias: small.joined.alias,
            where_: conjunction(tests),
            ..Written::plain(vec![key.clone()], Source::Named(table))
        };
        let test = Expr::InQuery {
            left: Box::new(own.clone()),
            query: Subquery {
                // Not `keys`: that is a guess, and far above what a LIKE or `=` of a text often
                // keeps.
                most: Some(Box::new(MostValues {
                    held: most as u64,
                    listed: most.min(repaid) as u64,
                })),
                ..Subquery::made(rows)
            },
            negated: false,
        };
        Some(Set {
            test,
            keeps: keys / values,
            steps,
            reads,
            saves: match is_near && kind == KeyKind::Integer {
                true => SAVED_FOR_EACH_READ,
                false => SAVED_BY_A_LIST,
            },
        })
    };
    (joins.links.iter().chain(&joins.equated))
        .filter_map(set)
        .collect()
}

/// Whether integers `between` of a key of `leaf`'s, from its least to its greatest, are few enough
/// to hold as bits.
pub(super) fn is_near(between: f64, leaf: &Leaf<'_, '_>) -> bool {
    between <= NEAR * leaf.rows
}

/// What `expr` is as a join's key, and how many values there are from its least to its greatest where
/// that is known, if it is a column of the table that `leaf` is.
pub(super) fn key_column(expr: &Expr<'_>, leaf: &Leaf<'_, '_>) -> Option<(KeyKind, Option<f64>)> {
    let (shape, at) = column_of(expr, leaf)?;
    Some((
        (shape.key)(at)?,
        (shape.values)(at).map(|values| values as f64),
    ))
}

/// The table that `leaf` is, and the place of its column that `expr` is.
pub(super) fn column_of<'s>(
    expr: &Expr<'_>,
    leaf: &Leaf<'_, 's>,
) -> Option<(&'s TableShape<'s>, usize)> {
    let (Expr::Name(Name::Column { column, .. }), Some(shape)) = (expr, leaf.shape) else {
        return None;
    };
    let named = |name: &&str| same_name(Ident(name), *column);
    Some((shape, shape.columns.iter().position(named)?))
}

/// [`Subquery::most`] of nested query `id` of `query`: `None` of one that no join implies.
pub fn implied_most(query: &Written<'_>, id: usize) -> Option<MostValues> {
    most_of(query, &|set| set.id == id)
}

/// [`Subquery::most`] of the first set in `query` that a join implies and that is one `of` those.
fn most_of(query: &Written<'_>, of: &impl Fn(&Subquery<'_>) -> bool) -> Option<MostValues> {
    fn within(expr: &Expr<'_>, of: &impl Fn(&Subquery<'_>) -> bool) -> Option<MostValues> {
        match expr {
            Expr::InQuery { query, .. } if of(query) && query.most.is_some() => {
                query.most.as_deref().copied()
            }
            _ => (children(expr).into_iter()).find_map(|child| within(child, of)),
        }
    }
    let own = exprs(query).into_iter().find_map(|expr| within(expr, of));
    own.or_else(|| {
        let nested = nested(query).into_iter();
        nested.fold(None, |found, one| found.or_else(|| most_of(one, of)))
    })
}

/// `query` without the test for nested query `id`, a set a join implies; every other nested query
/// keeps its number.
pub fn left_out(query: &mut Written<'_>, id: usize) {
    leave_out(query, &|set| set.id == id);
}

fn leave_out(query: &mut Written<'_>, of: &impl Fn(&Subquery<'_>) -> bool) {
    let tests = |expr: &Expr<'_>| matches!(expr, Expr::InQuery { query, .. } if of(query));
    let all = query.where_.take().map_or_else(Vec::new, conjuncts);
    query.where_ = conjunction(all.into_iter().filter(|one| !tests(one)).collect());
    // A rewrite may have moved it into another condition, where nothing is dropped for it.
    for expr in exprs_mut(query) {
        visit_mut(expr, &mut |expr| {
            if tests(expr) {
                *expr = Expr::truth(true);
            }
            true
        });
    }
    for (_, nested) in nested_mut(query) {
        leave_out(nested, of);
    }
}

#[cfg(test)]
mod tests;
