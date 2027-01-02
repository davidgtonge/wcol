//! INNER JOINs whose right side is a table of one row a key, small enough that every scan of the
//! left side can look its rows up there: each left row then finds its match where it is read, and
//! neither side is sent anywhere. Which those are is a guess from the footers ([`trees`]). A step
//! reads the right side into a [`Lookup`](wcol_exec::program::lookup::Lookup), and its reader is a query of the left side alone, with a
//! column of the match as an expression of its key ([`Expr::Found`]). Where the step finds two rows
//! of a key, or too many rows, the JOIN is joined as any other ([`hashed`]).

use wcol_exec::program::lookup::Shared;
use wcol_exec::program::result_columns::Print;
use wcol_predicate::CmpOp;

use super::fuse::conjuncts;
use super::implied::{column_of, is_near, key_column};
use super::inline::Answer;
use super::lower::same_name;
use super::order_joins::{JoinGraph, Leaf};
use super::walk::{nested, nested_mut};
use super::{Expr, Ident, Join, JoinKind, Joined, KeyKind, Name, NumberKind, Source, Written};

/// What a step read of a looked-up JOIN's right side: its rows, and the columns its reader names.
#[derive(Clone, Debug, PartialEq)]
pub struct LookupTable {
    pub rows: Shared,
    /// By name, where each is among the rows' columns: the key is none of them.
    pub columns: Vec<(String, Option<FoundColumn>)>,
}

/// A column of [`LookupTable::rows`]: its place among those, how it prints, and what DuckDB computes it as,
/// `None` of a text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FoundColumn {
    pub at: u32,
    pub print: Print,
    pub number: Option<NumberKind>,
}

/// How the left side of a looked-up JOIN finds its rows: the left side's key, the right side's
/// column that it equals, and what else a match has to pass.
pub(super) struct Found<'a> {
    pub key: Expr<'a>,
    pub of: Ident<'a>,
    pub rest: Vec<Expr<'a>>,
}

/// How `join`'s left side finds its right side's rows, where it looks them up and
/// [`super::nest_join`] has made that side a query.
pub(super) fn found<'a>(join: &Join<'a>) -> Option<Found<'a>> {
    let right = join.right.alias.filter(|_| join.looked_up)?;
    let mut rest = conjuncts(join.on.clone()?);
    let is_right = |expr: &Expr<'a>| matches!(expr, Expr::Name(Name::Column { table, .. }) if same_name(*table, right));
    let Expr::Compare {
        op: CmpOp::Eq,
        left,
        right,
    } = rest.remove(0)
    else {
        return None;
    };
    let (key, of) = match is_right(&right) {
        true => (*left, *right),
        false => (*right, *left),
    };
    match of {
        Expr::Name(Name::Column { column, .. }) if is_right(&of) => Some(Found {
            key,
            of: column,
            rest,
        }),
        _ => None,
    }
}

/// The column of nested query `id` of `query` by which the JOIN it is the right side of looks its
/// rows up, if one does.
pub(super) fn found_by<'a>(query: &Written<'a>, id: usize) -> Option<Ident<'a>> {
    let own = match &query.from.source {
        Source::Join(join) if is_nested(&join.right, id) => found(join).map(|found| found.of),
        _ => None,
    };
    own.or_else(|| {
        let nested = nested(query).into_iter();
        nested.fold(None, |by, nested| by.or_else(|| found_by(nested, id)))
    })
}

/// `query`, its JOIN to nested query `id` one that joins its rows instead of looking them up.
pub fn hashed(query: &mut Written<'_>, id: usize) {
    if let Source::Join(join) = &mut query.from.source {
        join.looked_up &= !is_nested(&join.right, id);
    }
    for (_, nested) in nested_mut(query) {
        hashed(nested, id);
    }
}

fn is_nested(side: &Joined<'_>, id: usize) -> bool {
    matches!(side.source, Source::Nested { id: own, .. } if own == id)
}

/// What `join`'s right side was read into, where its rows are looked up.
pub(super) fn looked_up<'a>(join: &Join<'_>, answers: &'a [Answer]) -> Option<&'a LookupTable> {
    let Source::Nested { id, .. } = join.right.source else {
        return None;
    };
    match answers.get(id) {
        Some(Answer::Lookup(table)) if join.looked_up => Some(table),
        _ => None,
    }
}

/// For each leaf of `joins` that another looks up, that one's place and the link they are joined
/// by. A leaf looks up those of no more rows than it keeps that its own keys find one row of each
/// (from the footers), and those look up others in turn, so that what the largest leaf's scan looks
/// up holds only the rows that theirs keep: a customer's order, by the customer's nation. Where a
/// graph is worth `graph_rows` rows sent to a join, as many are to be spared.
pub(super) fn trees(joins: &JoinGraph<'_, '_>, graph_rows: u64) -> Vec<Option<(usize, usize)>> {
    let leaves = &joins.leaves;
    let mut by: Vec<Option<(usize, usize)>> = vec![None; leaves.len()];
    let mut largest: Vec<usize> = (0..leaves.len()).collect();
    largest.sort_by(|&a, &b| leaves[b].rows.total_cmp(&leaves[a].rows));
    let mut is_in = vec![false; leaves.len()];
    for root in largest {
        if std::mem::replace(&mut is_in[root], true) || leaves[root].kept < graph_rows as f64 {
            continue;
        }
        let mut reached = vec![root];
        let mut next = 0;
        while let Some(&from) = reached.get(next) {
            next += 1;
            for (at, link) in joins.links.iter().enumerate() {
                let Some((to, own, key)) = link.from(from) else {
                    continue;
                };
                let finds = leaves[to].kept <= leaves[from].kept
                    && finds_one(own, &leaves[from], key, &leaves[to]);
                if !is_in[to] && finds {
                    is_in[to] = true;
                    by[to] = Some((from, at));
                    reached.push(to);
                }
            }
        }
    }
    by
}

/// Whether `own`, of leaf `from`, finds at most one row of `to` by its `key`, for all its footers
/// tell: a column of integers with room for as many as there are rows, and not for many times more.
/// `own` stands for `key` in what is computed of a match, so it has to be as wide.
fn finds_one(own: &Expr<'_>, from: &Leaf<'_, '_>, key: &Expr<'_>, to: &Leaf<'_, '_>) -> bool {
    let is_key = key_column(key, to).is_some_and(|(kind, between)| {
        let holds = between.is_some_and(|between| between >= to.rows && is_near(between, to));
        kind == KeyKind::Integer && holds
    });
    let is_integer = key_column(own, from).is_some_and(|(kind, _)| kind == KeyKind::Integer);
    let stored = |expr, leaf| column_of(expr, leaf).map(|(shape, at)| shape.stored[at]);
    let is_as_wide = stored(own, from) == stored(key, to);
    is_key && is_integer && is_as_wide && matches!(to.joined.source, Source::Named(_))
}

/// Leaf `root` with the leaves that `by` has it look up, and those they do, as one JOIN after
/// another, each with the link it finds its rows by for its ON; and the part of its rows they are
/// taken to keep. The one that keeps fewest goes first.
pub(super) fn joined<'a>(
    root: usize,
    joins: &JoinGraph<'a, '_>,
    by: &[Option<(usize, usize)>],
) -> (Joined<'a>, f64) {
    let leaf = &joins.leaves[root];
    let mut finds: Vec<_> = (by.iter().enumerate())
        .filter_map(|(at, by)| {
            by.filter(|(from, _)| *from == root)
                .map(|(_, link)| (at, link))
        })
        .map(|(at, link)| (joined(at, joins, by), link))
        .collect();
    finds.sort_by(|((_, a), _), ((_, b), _)| a.total_cmp(b));
    let own = (leaf.joined.clone(), leaf.kept / leaf.rows);
    finds
        .into_iter()
        .fold(own, |(left, kept), ((right, keeps), link)| {
            let join = Join {
                kind: JoinKind::Inner,
                left,
                right,
                on: Some(joins.links[link].on.clone()),
                using: Vec::new(),
                swapped: false,
                looked_up: true,
            };
            let source = Source::Join(Box::new(join));
            (
                Joined {
                    source,
                    alias: None,
                },
                kept * keeps,
            )
        })
}

#[cfg(test)]
mod tests;
