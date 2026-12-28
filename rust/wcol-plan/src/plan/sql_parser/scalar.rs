//! Correlated scalar subqueries, `(SELECT AVG(r.x) FROM r WHERE r.k = o.k AND p)` in a query
//! that reads `o`, each made a column of what that query reads, by a rule each: a grouped
//! query's are nested apart from its groups ([`groups_apart`]), an EXISTS on an inequality
//! compares the greatest or least of its rows, or both ([`extremes`]), a subquery of the table whose
//! groups `o` holds is fused with them ([`fused`]), and any other is joined to `o`
//! ([`super::beside`]). A pure rewrite of the syntax tree, which [`super::unnest`] applies.

use super::beside::beside;
use super::exists::{correlate, outer_column, sided, Correlated};
use super::fuse::{conjunction, conjuncts, fuse, unalias, Branch, Keep, Nulls};
use super::inline::{grouped, has_window};
use super::lower::{qualified, same_name};
use super::plan::{has_aggregate, output_name};
use super::split::{column, is_alias, nest};
use super::unnest::{
    column_of, covers, derived, hidden, nests, output_expr, reads, resolve, source_name, Ctes,
};
use super::walk::{children, children_mut, visit_all, visit_mut};
use super::{
    AggFn, Expr, Ident, Names, OrderItem, PlanError, SelectItem, Source, Stem, Subquery,
    TableShape, Written,
};
use wcol_predicate::CmpOp;

/// The most groups a subquery is told to read alone ([`first_groups`]): each scan of it holds
/// their keys as a list, which texts must fit in too.
pub(super) const FIRST_GROUPS: u64 = 4096;

/// A correlated subquery of aggregates, which is one row for each of its reader's.
pub(super) struct Lookup<'a> {
    /// The expressions of its reader's columns it equates with some of its own rows'.
    pub outer: Vec<Expr<'a>>,
    /// Its rows grouped by what those equal, selecting its aggregates, each under a name of its
    /// own.
    pub groups: Written<'a>,
    /// Its value for a group, reading those names.
    value: Expr<'a>,
}

/// Each correlated scalar subquery of `query` as columns of what `query` reads: two alike are
/// one. A SELECT item that holds one keeps the name it had, and a `*` the columns.
pub(super) fn scalars<'a>(
    query: &mut Written<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
        return Ok(());
    };
    let mut found: Vec<Written<'a>> = Vec::new();
    visit_all(query, &mut |expr| {
        found.extend(
            correlated(expr, outer)
                .filter(|own| !found.contains(own))
                .cloned(),
        );
        true
    });
    if found.is_empty() {
        return Ok(());
    }
    let of_groups = (query.select.iter().map(|item| &item.expr))
        .chain(&query.having)
        .chain(query.order_by.iter().map(|item| &item.expr))
        .any(|expr| of_group(expr, outer));
    if grouped(query) && of_groups {
        return Err(PlanError::Unsupported(
            "a grouped query's correlated subquery but on its keys, each under its own name",
        ));
    }
    let lookups = (found.iter().enumerate())
        .map(|(at, subquery)| lookup(subquery, outer, at, ctes, names))
        .collect::<Result<Vec<_>, _>>()?;
    let own = resolve(&query.from.source, ctes).map(|own| &own.select[..]);
    query.select = named(&query.select, own, outer, names)?;
    let (mut grouped, mut apart): (Vec<_>, Vec<_>) =
        (lookups.iter()).partition(|lookup| fused(query, &[lookup], ctes).is_some());
    let read = fused(query, &grouped, ctes);
    if read.is_none() {
        apart.append(&mut grouped);
    }
    visit_all(query, &mut |expr| {
        let at = correlated(expr, outer).and_then(|own| found.iter().position(|q| q == own));
        if let Some(at) = at {
            let joined = apart
                .iter()
                .any(|lookup| std::ptr::eq(*lookup, &lookups[at]));
            *expr = match joined {
                true => or_zero(&lookups[at]),
                false => lookups[at].value.clone(),
            };
        }
        at.is_none()
    });
    if let Some(read) = read {
        (query.from.source, query.alias) = (derived(read), Some(outer));
    }
    if apart.is_empty() {
        return Ok(());
    }
    beside(query, outer, &apart, ctes, names);
    Ok(())
}

/// `lookup`'s value where its reader may have no row of its groups: a COUNT is then 0.
fn or_zero<'a>(lookup: &Lookup<'a>) -> Expr<'a> {
    let count = |name: Ident<'a>| {
        let named = |item: &&SelectItem<'a>| item.alias == Some(name);
        let item = lookup.groups.select.iter().find(named);
        item.is_some_and(|item| {
            matches!(
                item.expr,
                Expr::Agg {
                    func: AggFn::Count,
                    ..
                }
            )
        })
    };
    let mut value = lookup.value.clone();
    visit_mut(&mut value, &mut |expr| {
        if matches!(*expr, Expr::Ident(name) if count(name)) {
            *expr = Expr::coalesce([expr.clone(), Expr::Int(0)]);
            return false;
        }
        true
    });
    value
}

/// The scalar subquery `expr` is, where it reads the query named `outer`.
pub(super) fn correlated<'e, 'a>(expr: &'e Expr<'a>, outer: Ident<'a>) -> Option<&'e Written<'a>> {
    match expr {
        Expr::Subquery(Subquery { query, .. }) if !outer_columns(query, outer).is_empty() => {
            Some(query)
        }
        _ => None,
    }
}

/// The columns of the query named `outer` that `inner`, nested in it, reads in its own clauses.
fn outer_columns<'a>(inner: &Written<'a>, outer: Ident<'a>) -> Vec<Ident<'a>> {
    let mut exprs: Vec<&Expr<'a>> = (inner.select.iter().map(|item| &item.expr))
        .chain(&inner.where_)
        .chain(&inner.group_by)
        .chain(&inner.having)
        .chain(inner.order_by.iter().map(|item| &item.expr))
        .collect();
    let mut found = Vec::new();
    while let Some(expr) = exprs.pop() {
        found.extend(outer_column(inner, outer, expr));
        exprs.extend(children(expr));
    }
    found
}

/// `select`, its `*` as the columns `own` names, which are `None` of a table's own, and each item
/// that holds a subquery correlated with the query named `outer` under the name it has as written.
pub(super) fn named<'a>(
    select: &[SelectItem<'a>],
    own: Option<&[SelectItem<'a>]>,
    outer: Ident<'a>,
    names: &'a Names,
) -> Result<Vec<SelectItem<'a>>, PlanError> {
    let mut items = Vec::with_capacity(select.len());
    for item in select {
        if item.expr.is_star() {
            let own = own.and_then(|own| item.expr.star_of(own));
            for column in own.ok_or(PlanError::Unsupported(
                "a * of a table without known columns, beside a correlated subquery",
            ))? {
                let expr = column.name().map(Expr::Ident);
                let expr = expr.ok_or(PlanError::Unsupported(
                    "a * of a column without a name, beside a correlated subquery",
                ))?;
                items.push(SelectItem { expr, alias: None });
            }
            continue;
        }
        let holds = reads(&item.expr, &|expr| correlated(expr, outer).is_some());
        let alias = || names.add(output_name(&item.expr));
        items.push(SelectItem {
            expr: item.expr.clone(),
            alias: item.alias.or_else(|| holds.then(alias)),
        });
    }
    Ok(items)
}

/// `subquery`, the statement's correlated one numbered `at` in its reader named `outer`: a query
/// of aggregates over the rows that equal the reader's columns, `COUNT`'s 0 and any other NULL
/// where there are none; or a query of the one row it may find ([`at_most_one`]), as the MAX of
/// it. Any other, which may give a row more, is refused.
fn lookup<'a>(
    subquery: &Written<'a>,
    outer: Ident<'a>,
    at: usize,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Result<Lookup<'a>, PlanError> {
    let Correlated {
        outer: of_outer,
        keys,
        residual,
        query: mut groups,
    } = correlate(subquery, outer);
    if !residual.is_empty() || keys.is_empty() {
        return Err(PlanError::Unsupported(
            "a correlated subquery but on equalities with the outer query's columns",
        ));
    }
    let cut = groups.offset.is_some_and(|rows| rows > 0) || groups.limit == Some(0);
    let grouped = !groups.group_by.is_empty() || groups.having.is_some() || groups.distinct;
    if cut || grouped || !groups.from.with.is_empty() {
        return Err(PlanError::Unsupported(
            "a correlated subquery with WITH, DISTINCT, GROUP BY, HAVING, OFFSET or LIMIT 0",
        ));
    }
    let [item] = groups.select.as_slice() else {
        return Err(PlanError::Invalid("a subquery of other than one column"));
    };
    let value = match has_aggregate(&item.expr) || !at_most_one(&groups, &keys, ctes) {
        true => item.expr.clone(),
        false => Expr::aggregate(AggFn::Max, item.expr.clone()),
    };
    let (value, aggregates) = over_aggregates(value, at, names);
    // Besides its aggregates the value reads its reader's columns alone.
    let own = |expr: &Expr<'a>| match expr {
        Expr::Ident(name) => !aggregates.iter().any(|item| item.alias == Some(*name)),
        Expr::Qualified { .. } => outer_column(subquery, outer, expr).is_none(),
        _ => nests(expr) || has_window(expr),
    };
    if aggregates.is_empty() || reads(&value, &own) {
        return Err(PlanError::Unsupported(
            "a correlated subquery that may give more than one row",
        ));
    }
    (groups.select, groups.group_by) = (aggregates, keys);
    (groups.order_by, groups.limit) = (Vec::new(), None);
    if !outer_columns(&groups, outer).is_empty() {
        return Err(PlanError::Unsupported(
            "a correlated subquery whose aggregate reads the outer query",
        ));
    }
    Ok(Lookup {
        outer: of_outer,
        groups,
        value,
    })
}

/// Whether `rows`, a subquery's, are at most one for each value of `keys`: those of a grouped
/// query, or a DISTINCT one, each of whose keys `keys` holds or `rows` equates with a constant.
fn at_most_one<'a>(rows: &Written<'a>, keys: &[Expr<'a>], ctes: &Ctes<'a>) -> bool {
    let name = rows.alias.or(source_name(&rows.from.source));
    let Some((read, name)) = resolve(&rows.from.source, ctes).zip(name) else {
        return false;
    };
    let mut uncut = read.clone();
    (uncut.offset, uncut.limit, uncut.from.with) = (None, None, Vec::new());
    let Some(groups) = Branch::of(uncut) else {
        return false;
    };
    let constant = |expr: &Expr<'a>| matches!(expr, Expr::Int(_) | Expr::Number(_) | Expr::Str(_));
    let fixed = |conjunct| match conjunct {
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } if constant(&right) => Some(*left),
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } if constant(&left) => Some(*right),
        _ => None,
    };
    let filter = rows.where_.clone().map_or_else(Vec::new, conjuncts);
    let found: Vec<Expr<'a>> = (filter.into_iter().filter_map(fixed))
        .chain(keys.iter().cloned())
        .filter_map(|key| output_expr(&groups, column_of(&key, name)?))
        .collect();
    groups.keys.iter().all(|key| found.contains(key))
}

/// `value` over its aggregates, each read by a name in `names` for the statement's correlated
/// subquery numbered `at`, and those: two alike are one.
fn over_aggregates<'a>(
    mut value: Expr<'a>,
    at: usize,
    names: &'a Names,
) -> (Expr<'a>, Vec<SelectItem<'a>>) {
    let mut aggregates: Vec<SelectItem<'a>> = Vec::new();
    visit_mut(&mut value, &mut |expr| {
        let aggregate = matches!(expr, Expr::Agg { .. });
        if aggregate {
            let found = aggregates.iter().find(|item| item.expr == *expr);
            let name = found.and_then(|item| item.alias).unwrap_or_else(|| {
                let name = names.made_up(Stem::Subquery, format_args!("{at}.{}", aggregates.len()));
                aggregates.push(SelectItem {
                    expr: expr.clone(),
                    alias: Some(name),
                });
                name
            });
            *expr = Expr::Ident(name);
        }
        !aggregate
    });
    (value, aggregates)
}

/// What `query` reads, groups of a table, with the aggregates of `lookups`, subqueries of that
/// table on the groups' keys: both one grouped query. A NULL key has none of a subquery's rows.
/// Where only the first groups in some order are read, those cut before `query` reads them or by
/// `query`, the grouped query reads their rows alone ([`first_groups`]).
fn fused<'a>(query: &Written<'a>, lookups: &[&Lookup<'a>], ctes: &Ctes<'a>) -> Option<Written<'a>> {
    lookups.first()?;
    let name = query.alias.or(source_name(&query.from.source))?;
    let mut groups = resolve(&query.from.source, ctes)?.clone();
    let (offset, limit) = (groups.offset.take(), groups.limit.take());
    let groups = Branch::of(groups).filter(|_| !hidden(&query.from.source, ctes))?;
    let first = match (offset, limit) {
        (None, None) => cut_by(query, &groups),
        (_, None) => None,
        (offset, Some(limit)) => in_full(&groups.order_by, &groups.select)
            .map(|order| (order, limit.saturating_add(offset.unwrap_or(0)))),
    };
    let first = first.and_then(|(order, rows)| first_groups(&groups, order, rows));
    let on_groups = |lookup: &&Lookup<'a>| {
        let branch = Branch::of(lookup.groups.clone())?;
        let column = |own| output_expr(&groups, column_of(own, name)?);
        let columns: Option<Vec<_>> = lookup.outer.iter().map(column).collect();
        (columns? == branch.keys && covers(&branch.keys, &groups)).then_some((branch, Keep::Either))
    };
    let own = lookups.iter().map(on_groups).collect::<Option<Vec<_>>>()?;
    let parts = [vec![(groups, Keep::Present)], own].concat();
    let (mut fused, selects) = fuse(parts, Nulls::Unmatched)?;
    fused.select.extend(selects.into_iter().skip(1).flatten());
    fused.where_ = conjunction(first.into_iter().chain(fused.where_).collect());
    (fused.offset, fused.limit) = (offset, limit);
    Some(fused)
}

/// The rows of the first `rows` of `groups` by `order`, and of those of a NULL key: `k IN (SELECT
/// k ... LIMIT rows) OR k IS NULL`, `k` the first key. Each group it keeps a row of is whole, so
/// the first of them are the first of all. `None` of more than [`FIRST_GROUPS`].
fn first_groups<'a>(groups: &Branch<'a>, order: Vec<OrderItem<'a>>, rows: u64) -> Option<Expr<'a>> {
    let key = groups.keys.first().filter(|_| rows <= FIRST_GROUPS)?;
    let keys = Written {
        where_: conjunction(groups.filter.clone()),
        group_by: groups.keys.clone(),
        having: groups.having.clone(),
        order_by: order,
        limit: Some(rows),
        ..Written::plain(vec![key.clone()], Source::Named(groups.source))
    };
    let listed = Expr::InQuery {
        left: Box::new(key.clone()),
        query: Subquery::made(keys),
        negated: false,
    };
    Some(Expr::Or(
        Box::new(listed),
        Box::new(Expr::is_null(key.clone())),
    ))
}

/// The order and number of the first of `groups` that `query`, which reads them all, keeps: none
/// where it filters, groups or windows them, or orders them by what they do not hold.
fn cut_by<'a>(query: &Written<'a>, groups: &Branch<'a>) -> Option<(Vec<OrderItem<'a>>, u64)> {
    let rows = query.limit?.saturating_add(query.offset.unwrap_or(0));
    let windowed = query.select.iter().any(|item| has_window(&item.expr));
    if query.distinct || query.where_.is_some() || grouped(query) || windowed {
        return None;
    }
    let outer = query.alias.or(source_name(&query.from.source))?;
    let mut order = in_full(&query.order_by, &query.select)?;
    let mut held = true;
    for item in &mut order {
        visit_mut(&mut item.expr, &mut |expr| {
            let named = matches!(expr, Expr::Ident(_) | Expr::Qualified { .. });
            let own = column_of(expr, outer).and_then(|own| output_expr(groups, own));
            held &= !nests(expr) && (!named || own.is_some());
            *expr = own.unwrap_or_else(|| std::mem::replace(expr, Expr::Null));
            !named
        });
    }
    held.then_some((order, rows))
}

/// `order` with each key that names an item of `select`, by its alias or its place, that item's
/// expression; `None` where one names an alias inside an expression.
fn in_full<'a>(order: &[OrderItem<'a>], select: &[SelectItem<'a>]) -> Option<Vec<OrderItem<'a>>> {
    let key = |item: &OrderItem<'a>| {
        let expr = match item.expr {
            Expr::Int(place) => {
                let upto = select.get(..usize::try_from(place).ok()?)?;
                let star = upto.iter().any(|item| item.expr.is_star());
                upto.last().filter(|_| !star)?.expr.clone()
            }
            Expr::Ident(name) if is_alias(&item.expr, select) => {
                let named = |item: &&SelectItem<'a>| item.alias.is_some_and(|own| own == name);
                select.iter().find(named)?.expr.clone()
            }
            _ if reads(&item.expr, &|expr| is_alias(expr, select)) => return None,
            _ => item.expr.clone(),
        };
        Some(OrderItem { expr, ..*item })
    };
    order.iter().map(key).collect()
}

/// `query`'s WHERE, each `x [NOT] IN (SELECT r.y FROM r WHERE p)` of it whose `p` reads `query`'s
/// rows as the `[NOT] EXISTS` it is: IN where such a row's `y` equals `x`, and NOT IN where none's
/// does, nor may, `x` or `y` being NULL.
pub(super) fn sets_as_exists(query: &mut Written<'_>) {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
        return;
    };
    let all = query.where_.take().map_or_else(Vec::new, conjuncts);
    let rewritten = all.into_iter().map(|conjunct| match &conjunct {
        Expr::InQuery {
            left,
            query: Subquery { query: set, .. },
            negated,
        } if !outer_columns(set, outer).is_empty() => {
            set_as_exists(left, set, outer, *negated).unwrap_or(conjunct)
        }
        _ => conjunct,
    });
    query.where_ = conjunction(rewritten.collect());
}

/// [`sets_as_exists`] of `left` and one `set`; `None` where the set is not of its WHERE's rows.
fn set_as_exists<'a>(
    left: &Expr<'a>,
    set: &Written<'a>,
    outer: Ident<'a>,
    negated: bool,
) -> Option<Expr<'a>> {
    let [item] = set.select.as_slice() else {
        return None;
    };
    if grouped(set) || set.limit.is_some() || set.offset.is_some() {
        return None;
    }
    let (left, value) = (qualified(left.clone(), outer), item.expr.clone());
    let equal = Expr::compare(CmpOp::Eq, value.clone(), left.clone());
    let unknown = [Expr::is_null(value), Expr::is_null(left)];
    let either = |left, right| Expr::Or(Box::new(left), Box::new(right));
    let found = match negated {
        false => equal,
        true => unknown.into_iter().fold(equal, either),
    };
    let mut rows = set.clone();
    (rows.distinct, rows.order_by) = (false, Vec::new());
    rows.where_ = conjunction(rows.where_.into_iter().chain([found]).collect());
    Some(Expr::Exists {
        query: Subquery::made(rows),
        negated,
    })
}

/// `query`'s WHERE, each `EXISTS (SELECT ... FROM r WHERE r.k = o.k AND p AND r.x > o.y)` of it,
/// correlated on one inequality besides equalities, as `(SELECT MAX(r.x) ...) > o.y`, or MIN for
/// `<`: it holds of some such row where it holds of the greatest, and is NULL, as good as false,
/// where there is none. NOT EXISTS holds there too, and where `o.y` is NULL. `r.x <> o.y` holds of
/// some row where it does of the least or the greatest, asked where a group has room for both
/// ([`has_room`]).
pub(super) fn extremes<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>, tables: &[TableShape<'_>]) {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
        return;
    };
    let all = query.where_.take().map_or_else(Vec::new, conjuncts);
    let rewritten = all.into_iter().map(|conjunct| match &conjunct {
        Expr::Exists {
            query: Subquery { query, .. },
            negated,
        } => extreme(query, outer, *negated, ctes, tables).unwrap_or(conjunct),
        _ => conjunct,
    });
    query.where_ = conjunction(rewritten.collect());
}

/// [`extremes`] of one EXISTS of `inner`, or NOT EXISTS.
fn extreme<'a>(
    inner: &Written<'a>,
    outer: Ident<'a>,
    negated: bool,
    ctes: &Ctes<'a>,
    tables: &[TableShape<'_>],
) -> Option<Expr<'a>> {
    let Correlated {
        outer: of_outer,
        keys,
        residual,
        query: mut rows,
    } = correlate(inner, outer);
    let [compared] = residual.as_slice() else {
        return None;
    };
    let (op, own, other) = sided(inner, outer, compared)?;
    let funcs = match op {
        CmpOp::Gt | CmpOp::GtEq => vec![AggFn::Max],
        CmpOp::Lt | CmpOp::LtEq => vec![AggFn::Min],
        CmpOp::NotEq if has_room(own, inner, ctes, tables) => vec![AggFn::Min, AggFn::Max],
        CmpOp::Eq | CmpOp::NotEq => return None,
    };
    let cut = rows.offset.is_some_and(|rows| rows > 0) || rows.limit == Some(0);
    // A value of the whole table that may be NULL is a literal, which no scan tests.
    let untested = negated && keys.is_empty();
    if cut || untested || rows.distinct || grouped(&rows) {
        return None;
    }
    let equalities =
        (of_outer.into_iter().zip(keys)).map(|(own, key)| Expr::compare(CmpOp::Eq, key, own));
    rows.where_ = conjunction(equalities.chain(rows.where_.take()).collect());
    (rows.order_by, rows.limit) = (Vec::new(), None);
    let values = funcs.into_iter().map(|func| {
        let expr = Expr::aggregate(func, own.clone());
        let mut rows = rows.clone();
        rows.select = vec![SelectItem { expr, alias: None }];
        Expr::Subquery(Subquery::made(rows))
    });
    let values: Vec<_> = values.collect();
    // Where there is no row, each value is NULL.
    let none = Expr::is_null(values.first()?.clone());
    let op = if negated { op.negated() } else { op };
    let compared = (values.into_iter()).map(|value| Expr::compare(op, value, other.clone()));
    let either = |left, right| Expr::Or(Box::new(left), Box::new(right));
    match negated {
        false => compared.reduce(either),
        true => {
            let all = conjunction(compared.collect())?;
            Some(either(either(none, Expr::is_null(other.clone())), all))
        }
    }
}

/// Whether a group has room for the MIN and MAX of `expr`, of the rows of `inner`, beside those of
/// other such: a column of a table that is not stored as bytes. Of any other expression, or a
/// query's column, the type is not known here.
fn has_room<'a>(
    expr: &Expr<'a>,
    inner: &Written<'a>,
    ctes: &Ctes<'a>,
    tables: &[TableShape<'_>],
) -> bool {
    let Source::Named(name) = inner.from.source else {
        return false;
    };
    let is_query = (inner.from.with.iter().map(|cte| cte.name))
        .chain(ctes.iter().map(|(cte, _)| *cte))
        .any(|cte| same_name(cte, name));
    let table = (tables.iter()).find(|table| same_name(Ident(table.name), name) && !is_query);
    let column = column_of(expr, inner.alias.unwrap_or(name));
    let Some((table, column)) = table.zip(column) else {
        return false;
    };
    let mut columns = table.columns.iter().zip(&table.is_bytes);
    columns.any(|(own, is_bytes)| same_name(Ident(own), column) && !is_bytes)
}

/// A grouped query whose SELECT list, HAVING or ORDER BY reads subqueries correlated with its
/// groups, as the row query that computes them, its groups nested in it: each key a subquery
/// reads, each other item, and each value beside a subquery, under a name in `names` if it has
/// none. HAVING's conjuncts that hold a subquery are the row query's WHERE.
pub(super) fn groups_apart<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
    let outer = query.alias.or(source_name(&query.from.source))?;
    let mut having = query.having.clone();
    if let Some(having) = &mut having {
        unalias(having, &query.select, &query.group_by);
    }
    let (above, within): (Vec<_>, Vec<_>) = (having.map_or_else(Vec::new, conjuncts))
        .into_iter()
        .partition(|conjunct| of_group(conjunct, outer));
    let exprs = (query.select.iter().map(|item| &item.expr))
        .chain(query.order_by.iter().map(|item| &item.expr));
    let any = !above.is_empty() || exprs.into_iter().any(|expr| of_group(expr, outer));
    let ordinal = query.group_by.iter().any(|key| matches!(key, Expr::Int(_)));
    if !any || query.group_by.is_empty() || query.distinct || ordinal {
        return None;
    }
    let mut select = query.select.clone();
    for item in &mut select {
        let named = item
            .name()
            .unwrap_or_else(|| names.add(output_name(&item.expr)));
        item.alias = Some(named);
    }
    let mut inner: Vec<_> = (select.iter())
        .filter(|item| !of_group(&item.expr, outer))
        .cloned()
        .collect();
    let mut lift = |expr: &mut Expr<'a>| lift_groups(expr, query, outer, &mut inner, names);
    for item in &mut select {
        lift(&mut item.expr)?;
    }
    let mut order = query.order_by.clone();
    for item in (order.iter_mut()).filter(|item| !is_alias(&item.expr, &query.select)) {
        lift(&mut item.expr)?;
    }
    let mut above = conjunction(above);
    above.iter_mut().try_for_each(lift)?;
    let within = Written {
        alias: Some(outer),
        having: conjunction(within),
        ..query.clone()
    };
    let mut apart = nest(within, inner, select, order);
    apart.where_ = above;
    Some(apart)
}

/// The columns of a query named `outer` that `expr`, a value, IN or EXISTS subquery in it, reads.
fn group_columns<'a>(expr: &Expr<'a>, outer: Ident<'a>) -> Vec<Ident<'a>> {
    match expr {
        Expr::Subquery(subquery)
        | Expr::InQuery {
            query: subquery, ..
        }
        | Expr::Exists {
            query: subquery, ..
        } => outer_columns(&subquery.query, outer),
        _ => Vec::new(),
    }
}

/// Whether `expr`, of a grouped query named `outer`, holds a subquery correlated with its groups,
/// not with the rows an aggregate reads.
fn of_group<'a>(expr: &Expr<'a>, outer: Ident<'a>) -> bool {
    match expr {
        Expr::Agg { .. } => false,
        _ => {
            !group_columns(expr, outer).is_empty()
                || children(expr)
                    .into_iter()
                    .any(|child| of_group(child, outer))
        }
    }
}

/// `expr`, of the groups of `query`, over the columns of `inner`: each part that holds no
/// correlated subquery read by name, and each key a subquery reads there under its own.
fn lift_groups<'a>(
    expr: &mut Expr<'a>,
    query: &Written<'a>,
    outer: Ident<'a>,
    inner: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<()> {
    let read = group_columns(expr, outer);
    if !read.is_empty() {
        for name in read {
            let key = (query.group_by.iter()).find(|key| column_of(key, outer) == Some(name))?;
            match inner.iter().find(|item| item.alias == Some(name)) {
                Some(item) => {
                    column_of(&item.expr, outer).filter(|own| *own == name)?;
                }
                None => inner.push(SelectItem {
                    expr: key.clone(),
                    alias: Some(name),
                }),
            }
        }
        return (children_mut(expr).into_iter())
            .try_for_each(|part| lift_groups(part, query, outer, inner, names));
    }
    let of_rows = |expr: &Expr<'a>| {
        nests(expr)
            || matches!(
                expr,
                Expr::Ident(_) | Expr::Qualified { .. } | Expr::Agg { .. }
            )
    };
    if !reads(expr, &of_rows) {
        return Some(());
    }
    if of_group(expr, outer) {
        return (children_mut(expr).into_iter())
            .try_for_each(|part| lift_groups(part, query, outer, inner, names));
    }
    let name = names.made_up(Stem::Group, inner.len());
    *expr = Expr::Ident(column(expr, name, inner)?);
    Some(())
}

#[cfg(test)]
mod tests;
