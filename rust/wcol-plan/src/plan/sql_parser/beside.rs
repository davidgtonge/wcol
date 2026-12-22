//! Correlated subqueries that do not fuse with the query that reads them, as a hash join of what
//! it reads with the rows they read: a value's as a LEFT JOIN of its aggregates by their keys
//! ([`beside`]), an EXISTS as a SEMI JOIN, and NOT EXISTS an ANTI JOIN, of the rows' distinct keys
//! ([`exists_join`]). Pure rewrites, one rule each, which [`super::unnest`] applies after those
//! that need no join.

use super::fuse::{conjunction, conjuncts, fuse, Branch, Keep, Nulls};
use super::scalar::{Lookup, FIRST_GROUPS};
use super::unnest::{
    correlate, derived, nests, outer_column, reads, resolve, source_name, Correlated, Ctes,
};
use super::walk::visit_mut;
use super::{
    Expr, Ident, Join, JoinKind, Joined, Names, PlanError, SelectItem, Source, Subquery, Written,
};
use wcol_predicate::CmpOp;

/// What a join names the rows of a subquery it reads.
const BESIDE: Ident<'static> = Ident("#s");

/// `query`, which names what it reads `outer`, LEFT JOINed to one grouping of the rows `lookups`
/// read by the keys they are correlated on, so that each of its rows has one row there or none.
/// Where it reads few rows, their first key's are the only ones grouped. `None` where `lookups`
/// are not of one source and the same keys.
pub(super) fn beside<'a>(
    query: &mut Written<'a>,
    outer: Ident<'a>,
    lookups: &[&Lookup<'a>],
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Option<()> {
    let of_outer = &lookups.first()?.outer;
    let mut groups = one_grouping(lookups)?;
    if few(&query.from.source, ctes) {
        let mut read = Written::plain(vec![of_outer.first()?.clone()], query.from.source.clone());
        read.alias = Some(outer);
        let listed = Expr::InQuery {
            left: Box::new(groups.group_by.first()?.clone()),
            query: Subquery {
                id: 0,
                query: Box::new(read),
            },
            negated: false,
        };
        groups.where_ = conjunction([listed].into_iter().chain(groups.where_).collect());
    }
    let keys = groups.group_by.clone();
    let (selected, on) = equated(of_outer, keys, names);
    groups.select.splice(0..0, selected);
    joined(query, outer, JoinKind::Left, derived(groups), on);
    Some(())
}

/// Whether `source` is a query that a LIMIT cuts to [`FIRST_GROUPS`] rows or fewer.
fn few<'a>(source: &Source<'a>, ctes: &Ctes<'a>) -> bool {
    let limit = resolve(source, ctes).and_then(|read| read.limit);
    limit.is_some_and(|rows| rows <= FIRST_GROUPS)
}

/// The grouped queries of `lookups` as one, by the first's keys: fused, each aggregate of its own
/// rows, where they are several.
fn one_grouping<'a>(lookups: &[&Lookup<'a>]) -> Option<Written<'a>> {
    if let [lookup] = lookups {
        return Some(lookup.groups.clone());
    }
    let branches = (lookups.iter())
        .map(|lookup| Branch::of(lookup.groups.clone()))
        .collect::<Option<Vec<_>>>()?;
    let pairs = |at: usize| (lookups[at].outer.iter()).zip(&branches[at].keys);
    let alike = |at| pairs(at).all(|pair| pairs(0).any(|first| pair == first));
    if !(1..lookups.len()).all(alike) {
        return None;
    }
    let parts = branches.iter().map(|branch| (branch.clone(), Keep::Either));
    let (mut fused, selects) = fuse(parts.collect(), Nulls::Equal)?;
    fused.select = selects.into_iter().flatten().collect();
    Some(fused)
}

/// `query`'s one `[NOT] EXISTS` that is still a conjunct of its WHERE, correlated on several
/// equalities or on more than equalities, as a SEMI or ANTI JOIN with the distinct values the ON
/// reads of its rows. Several are refused, and one with no equality.
pub(super) fn exists_join<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
        return Ok(());
    };
    let all = query.where_.clone().map_or_else(Vec::new, conjuncts);
    let (found, rest): (Vec<_>, Vec<_>) =
        (all.into_iter()).partition(|conjunct| matches!(conjunct, Expr::Exists { .. }));
    let (inner, negated) = match found.as_slice() {
        [] => return Ok(()),
        [Expr::Exists { query, negated }] => (query, *negated),
        _ => {
            return Err(PlanError::Unsupported(
                "several EXISTS on more than one equality each in one query",
            ))
        }
    };
    let Correlated {
        outer: of_outer,
        keys,
        mut residual,
        query: mut rows,
    } = correlate(&inner.query, outer);
    if of_outer.is_empty() || residual.iter().any(|expr| reads(expr, &nests)) {
        return Err(PlanError::Unsupported(
            "a correlated EXISTS but on an equality of its columns with the outer query's",
        ));
    }
    let (mut selected, mut on) = equated(&of_outer, keys, names);
    for conjunct in &mut residual {
        visit_mut(conjunct, &mut |expr| {
            let column = matches!(expr, Expr::Ident(_) | Expr::Qualified { .. })
                && outer_column(&inner.query, outer, expr).is_none();
            if column {
                *expr = beside_column(expr, &mut selected, names);
            }
            !column
        });
    }
    on.append(&mut residual);
    rows.group_by = selected.iter().map(|item| item.expr.clone()).collect();
    (rows.select, rows.order_by, rows.limit) = (selected, Vec::new(), None);
    let kind = match negated {
        false => JoinKind::Semi,
        true => JoinKind::Anti,
    };
    query.where_ = conjunction(rest);
    joined(query, outer, kind, derived(rows), on);
    Ok(())
}

/// Each of `of_outer`, expressions of the outer query, equated with that of `keys`, of a
/// subquery's rows, in its place: the SELECT items that name `keys`, and the ON's conjuncts.
fn equated<'a>(
    of_outer: &[Expr<'a>],
    keys: Vec<Expr<'a>>,
    names: &'a Names,
) -> (Vec<SelectItem<'a>>, Vec<Expr<'a>>) {
    let mut selected = Vec::with_capacity(keys.len());
    let on = (of_outer.iter().zip(&keys))
        .map(|(own, key)| Expr::Compare {
            op: CmpOp::Eq,
            left: Box::new(own.clone()),
            right: Box::new(beside_column(key, &mut selected, names)),
        })
        .collect();
    (selected, on)
}

/// `expr`, of a subquery's rows, as the join reads it: the item of `selected` that names it, which
/// gains one where none does.
fn beside_column<'a>(
    expr: &Expr<'a>,
    selected: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Expr<'a> {
    let named = selected.iter().find(|item| item.expr == *expr);
    let column = named.and_then(|item| item.alias).unwrap_or_else(|| {
        let name = names.add(format!("#k{}", selected.len()));
        selected.push(SelectItem {
            expr: expr.clone(),
            alias: Some(name),
        });
        name
    });
    Expr::Qualified {
        table: BESIDE,
        column,
    }
}

/// `query`, which names what it reads `outer`, reading it joined to `rows` on `on` instead.
fn joined<'a>(
    query: &mut Written<'a>,
    outer: Ident<'a>,
    kind: JoinKind,
    rows: Source<'a>,
    on: Vec<Expr<'a>>,
) {
    let Some(on) = conjunction(on) else {
        return;
    };
    let source = std::mem::replace(&mut query.from.source, Source::OneRow);
    let side = |source, alias| Joined {
        source,
        alias: Some(alias),
    };
    query.from.source = Source::Join(Box::new(Join {
        kind,
        left: side(source, outer),
        right: side(rows, BESIDE),
        on,
    }));
    query.alias = None;
}

#[cfg(test)]
mod tests;
