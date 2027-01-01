//! An EXISTS that is a value, or reads nothing of the query around it, as one
//! ([`exists_values`]). EXISTS and IN in a WHERE, fused with the query that reads them or with the
//! grouped query it reads ([`semi_join`]), or an EXISTS as IN of the keys its rows have
//! ([`exists_to_in`]); and a nested query split on what its WHERE reads of the query around it
//! ([`correlate`]).

use super::fuse::{conjunction, conjuncts, fuse, of_keys, Branch, Keep, Nulls};
use super::inline::grouped;
use super::lower::same_name;
use super::nest_join::names_outer;
use super::unnest::{
    branch_read, branch_through, column_of, covers, derived, nests, output_expr, reads, resolve,
    Ctes,
};
use super::walk::{children_mut, exprs_mut, visit_queries};
use super::{
    AggFn, Expr, Ident, PlanError, Query, SelectItem, Source, Subquery, TableShape, Written,
};
use wcol_predicate::CmpOp;

/// Each `EXISTS (inner)` in `query`, or in one nested in it, as a value, but for a conjunct of a
/// WHERE or HAVING that reads the row it tests, which a join runs.
pub(super) fn exists_values(query: &mut Written<'_>) -> Result<(), PlanError> {
    let mut made = Ok(());
    visit_queries(query, &mut |query| {
        if made.is_ok() {
            made = values_of(query);
        }
    });
    made
}

/// [`exists_values`] of `query`'s own clauses.
fn values_of(query: &mut Written<'_>) -> Result<(), PlanError> {
    let mut tests = [query.where_.take(), query.having.take()];
    (tests.iter_mut().flatten()).try_for_each(|test| values_in(test, true))?;
    (exprs_mut(query).into_iter()).try_for_each(|expr| values_in(expr, false))?;
    [query.where_, query.having] = tests;
    Ok(())
}

/// Each EXISTS in `expr`, its nested queries aside, as a value: one for every row where its query
/// reads nothing of the queries around it ([`is_there`]), else whether that has more rows than 0,
/// counted for each row. Of `expr`, a conjunct that is one of the latter stays if `joined`.
fn values_in(expr: &mut Expr<'_>, joined: bool) -> Result<(), PlanError> {
    match expr {
        Expr::And(left, right) if joined => {
            values_in(left, joined)?;
            return values_in(right, joined);
        }
        Expr::Exists { query, negated } => {
            let (rows, negated) = (&query.query, *negated);
            if !names_outer(rows, &[]) {
                *expr = is_there(rows, negated);
            } else if !joined {
                *expr = counted(rows, negated)?;
            }
            return Ok(());
        }
        _ => {}
    }
    (children_mut(expr).into_iter()).try_for_each(|child| values_in(child, false))
}

/// Whether `rows` has a row, or if `negated` whether it has none.
fn is_there<'a>(rows: &Written<'a>, negated: bool) -> Expr<'a> {
    let mut first = Written::plain(vec![Expr::Int(1)], derived(rows.clone()));
    first.limit = Some(1);
    Expr::IsNull {
        left: Box::new(Expr::Subquery(Subquery::made(first))),
        negated: !negated,
    }
}

/// Whether `rows`, which read the row of the query around them, are more than 0, or if `negated`
/// 0.
fn counted<'a>(rows: &Written<'a>, negated: bool) -> Result<Expr<'a>, PlanError> {
    check_kept(rows)?;
    let count = Written {
        select: vec![SelectItem {
            expr: Expr::aggregate(AggFn::Count, Expr::Star),
            alias: None,
        }],
        ..rows.clone()
    };
    let op = match negated {
        true => CmpOp::Eq,
        false => CmpOp::Gt,
    };
    let count = Expr::Subquery(Subquery::made(count));
    Ok(Expr::compare(op, count, Expr::Int(0)))
}

/// A conjunct of a WHERE that keeps the rows whose `columns` equal, in order, the `keys` of a
/// grouped query of the outer query's source, or those whose do not: EXISTS correlated on
/// equalities, or IN of a column.
struct Semi<'a> {
    columns: Vec<Ident<'a>>,
    branch: Branch<'a>,
    keys: Vec<Expr<'a>>,
    keep: Keep,
}

/// A semi-join of `query`'s WHERE ([`Semi`]) fused with `query`, where it groups by those columns
/// and is not better counted apart ([`counts_apart`]), where it can be ([`may_join`]), else with
/// the grouped query it reads, where that one does and selects them.
pub(super) fn semi_join<'a>(
    query: &mut Written<'a>,
    ctes: &Ctes<'a>,
    tables: &[TableShape<'_>],
) -> Result<(), PlanError> {
    let Some(outer) = query.name() else {
        return Ok(());
    };
    let conjuncts = query.where_.clone().map_or_else(Vec::new, conjuncts);
    for (at, conjunct) in conjuncts.iter().enumerate() {
        let Some(semi) = semi(conjunct, outer, ctes)? else {
            continue;
        };
        let mut rest = query.clone();
        let others = conjuncts
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != at);
        rest.where_ = conjunction(others.map(|(_, conjunct)| conjunct.clone()).collect());
        let mut uncut = rest.clone();
        (uncut.offset, uncut.limit, uncut.from.with) = (None, None, Vec::new());
        let joins = |left: &Branch<'a>| may_join(left.source, &semi.columns, ctes, tables);
        let own = Branch::of(uncut).filter(|left| !(counts_apart(left, &semi) && joins(left)));
        let own = own.map(|left| (left, false));
        let read = branch_read(&rest.from.source, ctes).map(|left| (left, true));
        let fused = own.into_iter().chain(read).find_map(|(left, reads)| {
            let column = |column: &Ident<'a>| match reads {
                false => Some(Expr::Ident(*column)),
                true => output_expr(&left, *column),
            };
            let keys = semi
                .columns
                .iter()
                .map(column)
                .collect::<Option<Vec<_>>>()?;
            let keyed = keys == semi.keys && covers(&keys, &left);
            let parts = vec![(left, Keep::Present), (semi.branch.clone(), semi.keep)];
            let (fused, _) = keyed.then(|| fuse(parts, Nulls::Unmatched)).flatten()?;
            Some((fused, reads))
        });
        let Some((fused, reads)) = fused else {
            continue;
        };
        if reads {
            (rest.from.source, rest.alias) = (derived(fused), Some(outer));
            *query = rest;
        } else {
            let cut = (rest.offset, rest.limit);
            *query = fused;
            (query.offset, query.limit, query.from.with) = (cut.0, cut.1, rest.from.with);
        }
        return Ok(());
    }
    Ok(())
}

/// Whether `outer`, which groups by the keys of `semi`, is run for the groups that one keeps, once
/// they are known, and not fused with it: where it holds each value of a COUNT(DISTINCT) or of a
/// quantile, which fused it would hold for every group, and `semi` may keep few of them.
fn counts_apart<'a>(outer: &Branch<'a>, semi: &Semi<'a>) -> bool {
    let of = &semi.branch;
    let kept = |filter: &Expr<'a>| of_keys(filter, &of.keys) || outer.filter.contains(filter);
    let few = of.having.is_some() || !of.filter.iter().all(kept);
    let holds_values = |expr: &Expr<'a>| {
        matches!(expr, Expr::Agg { func, distinct, .. }
            if *distinct || matches!(func, AggFn::Quantile(_)))
    };
    let mut values = (outer.select.iter().map(|item| &item.expr))
        .chain(&outer.having)
        .chain(outer.order_by.iter().map(|item| &item.expr));
    semi.keep == Keep::Present && few && values.any(|expr| reads(expr, &holds_values))
}

/// Whether `columns` of `source` are keys a join takes, as `source` is joined by them to a set too
/// large to list: not where it is a WITH query, of whose columns nothing is known.
fn may_join(
    source: Ident<'_>,
    columns: &[Ident<'_>],
    ctes: &Ctes<'_>,
    tables: &[TableShape<'_>],
) -> bool {
    let table = tables
        .iter()
        .find(|table| same_name(Ident(table.name), source));
    let joins = |table: &TableShape<'_>| {
        let joins_on = |column| {
            let mut named = table.columns.iter().enumerate();
            named.any(|(at, &name)| same_name(Ident(name), column) && (table.key)(at).is_some())
        };
        columns.iter().all(|&column| joins_on(column))
    };
    !ctes.iter().any(|(cte, _)| same_name(*cte, source)) && table.is_some_and(joins)
}

/// `conjunct` as a semi-join of the query named `outer`, if it is one whose query is grouped,
/// or groups, by its keys.
fn semi<'a>(
    conjunct: &Expr<'a>,
    outer: Ident<'a>,
    ctes: &Ctes<'a>,
) -> Result<Option<Semi<'a>>, PlanError> {
    let (columns, branch, keys, keep) = match conjunct {
        Expr::Exists { query, negated } => {
            let split = exists_on(&query.query, outer)?;
            let column = |expr| column_of(expr, outer);
            let columns = split.outer.iter().map(column).collect::<Option<Vec<_>>>();
            let equal = !split.outer.is_empty() && split.residual.is_empty();
            let Some(columns) = columns.filter(|_| equal) else {
                return Ok(None);
            };
            let keep = if *negated {
                Keep::Absent
            } else {
                Keep::Present
            };
            let Some((branch, keys)) = exists_branch(&split.query, split.keys, ctes) else {
                return Ok(None);
            };
            (columns, branch, keys, keep)
        }
        Expr::InQuery {
            left,
            query,
            negated: false,
        } => {
            let column = column_of(left, outer);
            let branch = branch_through(&query.query, ctes);
            let Some((column, branch)) = column.zip(branch) else {
                return Ok(None);
            };
            let [item] = branch.select.as_slice() else {
                return Ok(None);
            };
            let key = item.expr.clone();
            (vec![column], branch, vec![key], Keep::Present)
        }
        _ => return Ok(None),
    };
    let covered = covers(&keys, &branch);
    Ok(covered.then_some(Semi {
        columns,
        branch,
        keys,
        keep,
    }))
}

/// A query nested in another, split on what its WHERE reads of that one.
pub(super) struct Correlated<'a> {
    /// The expressions of the outer query it equates with expressions of its own rows, and those.
    pub outer: Vec<Expr<'a>>,
    pub keys: Vec<Expr<'a>>,
    /// Its other conjuncts that read the outer query.
    pub residual: Vec<Expr<'a>>,
    /// The query without any of them.
    pub query: Written<'a>,
}

/// `inner`, nested in the query named `outer`, split on what its WHERE reads of it.
pub(super) fn correlate<'a>(inner: &Written<'a>, outer: Ident<'a>) -> Correlated<'a> {
    let mut split = Correlated {
        outer: Vec::new(),
        keys: Vec::new(),
        residual: Vec::new(),
        query: inner.clone(),
    };
    let mut rest = Vec::new();
    for conjunct in inner.where_.clone().map_or_else(Vec::new, conjuncts) {
        match (
            sided(inner, outer, &conjunct),
            reads_of(inner, outer, &conjunct),
        ) {
            (Some((CmpOp::Eq, own, other)), _) => {
                split.outer.push(other.clone());
                split.keys.push(own.clone());
            }
            (_, Side { outer: true, .. }) => split.residual.push(conjunct),
            _ => rest.push(conjunct),
        }
    }
    split.query.where_ = conjunction(rest);
    split
}

/// Whether an expression reads the rows of the query it is in, or of the one around that.
struct Side {
    own: bool,
    outer: bool,
}

/// What `expr`, in the query `inner` nested in the one named `outer`, reads. A query in it may
/// read either.
fn reads_of<'a>(inner: &Written<'a>, outer: Ident<'a>, expr: &Expr<'a>) -> Side {
    let of_outer = |expr: &Expr<'a>| outer_column(inner, outer, expr).is_some();
    let of_own = |expr: &Expr<'a>| {
        matches!(expr, Expr::Ident(_) | Expr::Qualified { .. }) && !of_outer(expr) || nests(expr)
    };
    Side {
        own: reads(expr, &of_own),
        outer: reads(expr, &of_outer),
    }
}

/// `expr`, in the query `inner` nested in the one named `outer`, as a comparison of an expression
/// of `inner`'s rows alone, its left side, with one of the outer query's alone.
pub(super) fn sided<'e, 'a>(
    inner: &Written<'a>,
    outer: Ident<'a>,
    expr: &'e Expr<'a>,
) -> Option<(CmpOp, &'e Expr<'a>, &'e Expr<'a>)> {
    let Expr::Compare { op, left, right } = expr else {
        return None;
    };
    let side = |expr| reads_of(inner, outer, expr);
    match (side(left), side(right)) {
        (
            Side {
                own: true,
                outer: false,
            },
            Side {
                own: false,
                outer: true,
            },
        ) => Some((*op, left, right)),
        (
            Side {
                own: false,
                outer: true,
            },
            Side {
                own: true,
                outer: false,
            },
        ) => Some((op.mirror(), right, left)),
        _ => None,
    }
}

/// The column of the query named `outer` that `expr`, in the query `inner` nested in it, names, if
/// it names one: a name qualified so, unless `inner` reads a source of that name itself.
pub(super) fn outer_column<'a>(
    inner: &Written<'a>,
    outer: Ident<'a>,
    expr: &Expr<'a>,
) -> Option<Ident<'a>> {
    let own = inner.name();
    match *expr {
        Expr::Qualified { table, column }
            if same_name(table, outer) && !own.is_some_and(|own| same_name(own, table)) =>
        {
            Some(column)
        }
        _ => None,
    }
}

/// [`correlate`] of an EXISTS's query ([`check_kept`]).
fn exists_on<'a>(inner: &Written<'a>, outer: Ident<'a>) -> Result<Correlated<'a>, PlanError> {
    check_kept(inner)?;
    Ok(correlate(inner, outer))
}

/// Refuses an EXISTS's query `inner` with a clause by which it has other rows than those its WHERE
/// keeps.
fn check_kept(inner: &Written<'_>) -> Result<(), PlanError> {
    if inner.distinct || grouped(inner) {
        return Err(PlanError::Unsupported(
            "an EXISTS of a query that groups or aggregates",
        ));
    }
    if inner.may_skip_all() {
        return Err(PlanError::Unsupported("an EXISTS with OFFSET or LIMIT 0"));
    }
    Ok(())
}

/// The grouped query an EXISTS's query keyed by `exprs` is: the one it reads, which selects
/// them, where it has no other predicate, else itself grouped by them; and its keys. `None`
/// where it has a WITH of its own, whose names are not its reader's.
fn exists_branch<'a>(
    inner: &Written<'a>,
    exprs: Vec<Expr<'a>>,
    ctes: &Ctes<'a>,
) -> Option<(Branch<'a>, Vec<Expr<'a>>)> {
    if !inner.from.with.is_empty() {
        return None;
    }
    if inner.where_.is_none() && resolve(&inner.from.source, ctes).is_some() {
        let name = inner.name()?;
        let branch = branch_read(&inner.from.source, ctes)?;
        let keys = exprs
            .iter()
            .map(|expr| output_expr(&branch, column_of(expr, name)?));
        let keys = keys.collect::<Option<_>>()?;
        return Some((branch, keys));
    }
    let grouped = Query {
        group_by: exprs,
        ..inner.clone()
    };
    let branch = Branch::of(grouped)?;
    let keys = branch.keys.clone();
    Some((branch, keys))
}

/// Each `[NOT] EXISTS` left in `query`'s WHERE, correlated on one equality alone, as IN of the
/// keys its rows have: where it and `query` read one table, only those `query`'s rows have too,
/// fused ([`reduced`]). NOT EXISTS keeps a NULL key, which NOT IN would not.
pub(super) fn exists_to_in<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>) -> Result<(), PlanError> {
    let Some(outer) = query.name() else {
        return Ok(());
    };
    let all = query.where_.clone().map_or_else(Vec::new, conjuncts);
    let plain_filter: Vec<_> = (all.iter())
        .filter(|conjunct| !reads(conjunct, &nests))
        .cloned()
        .collect();
    let mut rewritten = Vec::with_capacity(all.len());
    for conjunct in all {
        let Expr::Exists { query: of, negated } = &conjunct else {
            rewritten.push(conjunct);
            continue;
        };
        let negated = *negated;
        let split = exists_on(&of.query, outer)?;
        let ([left], [key], []) = (&split.outer[..], &split.keys[..], &split.residual[..]) else {
            rewritten.push(conjunct);
            continue;
        };
        let (left, inner) = (left.clone(), split.query);
        let not_null = Expr::not_null(key.clone());
        let keys = reduced(query, &plain_filter, &left, &inner, key, ctes).unwrap_or_else(|| {
            let mut keys = grouped_by(inner, key.clone());
            keys.where_ =
                conjunction([keys.where_.take().into_iter().collect(), vec![not_null]].concat());
            keys
        });
        let filter = Expr::InQuery {
            left: Box::new(left.clone()),
            query: Subquery::made(keys),
            negated,
        };
        let null = Expr::is_null(left);
        rewritten.push(match negated {
            false => filter,
            true => Expr::Or(Box::new(null), Box::new(filter)),
        });
    }
    query.where_ = conjunction(rewritten);
    Ok(())
}

/// The keys both `query`'s rows that `filter` keeps and `inner`'s rows have, `left` of the one
/// and `key` of the other, as one grouped query of the table both read: fewer than `inner`'s
/// keys alone, where few of them are `query`'s.
fn reduced<'a>(
    query: &Written<'a>,
    filter: &[Expr<'a>],
    left: &Expr<'a>,
    inner: &Written<'a>,
    key: &Expr<'a>,
    ctes: &Ctes<'a>,
) -> Option<Written<'a>> {
    let table = |query: &Written<'a>| match query.from.source {
        Source::Named(name) if resolve(&query.from.source, ctes).is_none() => Some(name),
        _ => None,
    };
    let (outer, read) = table(query).zip(table(inner))?;
    if !same_name(outer, read) {
        return None;
    }
    let mut rows = Written::plain(Vec::new(), query.from.source.clone());
    (rows.alias, rows.where_) = (query.alias, conjunction(filter.to_vec()));
    let rows = grouped_by(rows, left.clone());
    let keys = grouped_by(inner.clone(), key.clone());
    let parts = vec![
        (Branch::of(rows)?, Keep::Present),
        (Branch::of(keys)?, Keep::Present),
    ];
    fuse(parts, Nulls::Unmatched).map(|(fused, _)| fused)
}

/// `query`'s rows grouped by `key`, which it selects, uncut.
fn grouped_by<'a>(mut query: Written<'a>, key: Expr<'a>) -> Written<'a> {
    query.select = vec![SelectItem {
        expr: key.clone(),
        alias: None,
    }];
    (query.group_by, query.order_by) = (vec![key], Vec::new());
    (query.offset, query.limit) = (None, None);
    query
}
