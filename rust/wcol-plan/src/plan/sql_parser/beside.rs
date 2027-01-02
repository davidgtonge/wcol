//! Correlated subqueries that do not fuse with the query that reads them, as a hash join of what
//! it reads with the rows they read: a value's as a LEFT JOIN of its aggregates by their keys
//! ([`beside`]), an EXISTS as a SEMI JOIN, and NOT EXISTS an ANTI JOIN, of the rows' distinct keys
//! ([`exists_joins`]), several of them nested ([`joins_apart`]). Pure rewrites, one rule each,
//! which [`super::unnest`] applies after those that need no join. A set `IN` tests that is too
//! large to list is joined so too, once its size is known ([`set_joined`]).

use super::exists::{correlate, outer_column, Correlated};
use super::fuse::{conjunction, conjuncts, fuse, Branch, Keep, Nulls};
use super::inline::grouped;
use super::lower::same_name;
use super::nest_join::{nest_join, reads_only};
use super::scalar::{Lookup, FIRST_GROUPS};
use super::unnest::{column_of, derived, nests, reads, resolve, Ctes};
use super::walk::{children, exprs, nested, nested_mut, visit_all, visit_mut};
use super::{
    Expr, Ident, Join, JoinKind, Joined, Name, Names, PlanError, SelectItem, Source, Stem,
    Subquery, Written,
};
use wcol_predicate::CmpOp;

/// What a join names the rows of a subquery it reads.
const BESIDE: Ident<'static> = Stem::Subquery.name();
/// What it names what a query without a name reads.
const READ: Ident<'static> = Stem::Outer.name();
/// What it names the one column of a set.
const VALUE: Ident<'static> = Stem::Value.name();

/// `query`, which names what it reads `outer`, LEFT JOINed to the rows `lookups` read, grouped by
/// the keys they are correlated on, so that each of its rows has one row there or none: to one
/// grouping where they are all of one source and the same keys, else to one each. Where it reads
/// few rows, their first key's are the only ones grouped.
pub(super) fn beside<'a>(
    query: &mut Written<'a>,
    outer: Ident<'a>,
    lookups: &[&Lookup<'a>],
    ctes: &Ctes<'a>,
    names: &'a Names,
) {
    let few = few(&query.from.source, ctes).then(|| query.from.source.clone());
    let groupings = match one_grouping(lookups) {
        Some(groups) => vec![(&lookups[0].outer, groups)],
        None => (lookups.iter().map(|one| (&one.outer, one.groups.clone()))).collect(),
    };
    for (of_outer, mut groups) in groupings {
        if let Some(source) = &few {
            let mut read = Written::plain(vec![of_outer[0].clone()], source.clone());
            read.alias = Some(outer);
            let listed = Expr::InQuery {
                left: Box::new(groups.group_by[0].clone()),
                query: Subquery::made(read),
                negated: false,
            };
            groups.where_ = conjunction([listed].into_iter().chain(groups.where_).collect());
        }
        let beside = next_name(query, names);
        let (selected, on) = equated(of_outer, groups.group_by.clone(), beside, names);
        groups.select.splice(0..0, selected);
        joined(query, outer, JoinKind::Left, (derived(groups), beside), on);
    }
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

/// Each `[NOT] EXISTS` that is still a conjunct of `query`'s WHERE, correlated on several
/// equalities or on more than equalities, as a SEMI or ANTI JOIN with the distinct values the ON
/// reads of its rows. One with no equality is refused.
pub(super) fn exists_joins<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let Some(outer) = query.alias.or(joined_name(&query.from.source)) else {
        return Ok(());
    };
    let all = query.where_.take().map_or_else(Vec::new, conjuncts);
    let mut rest = Vec::with_capacity(all.len());
    for conjunct in all {
        match conjunct {
            Expr::Exists {
                query: inner,
                negated,
            } => exists_join(query, outer, &inner.query, negated, names)?,
            conjunct => rest.push(conjunct),
        }
    }
    query.where_ = conjunction(rest);
    Ok(())
}

/// `query`, which names what it reads `outer`, as its SEMI JOIN with the distinct values of the
/// rows of `inner`, an EXISTS's query, or if `negated` its ANTI JOIN.
fn exists_join<'a>(
    query: &mut Written<'a>,
    outer: Ident<'a>,
    inner: &Written<'a>,
    negated: bool,
    names: &'a Names,
) -> Result<(), PlanError> {
    let Correlated {
        outer: of_outer,
        keys,
        mut residual,
        query: mut rows,
    } = correlate(inner, outer);
    if of_outer.is_empty() || residual.iter().any(|expr| reads(expr, &nests)) {
        return Err(PlanError::Unsupported(
            "a correlated EXISTS but on an equality of its columns with the outer query's",
        ));
    }
    let beside = next_name(query, names);
    let (mut selected, mut on) = equated(&of_outer, keys, beside, names);
    for conjunct in &mut residual {
        visit_mut(conjunct, &mut |expr| {
            let column =
                matches!(expr, Expr::Name(_)) && outer_column(inner, outer, expr).is_none();
            if column {
                *expr = beside_column(expr, &mut selected, beside, names);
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
    joined(query, outer, kind, (derived(rows), beside), on);
    Ok(())
}

/// `query`, where it is joined here more than once, reading a query of all but the last join
/// ([`nest_join`]), each column it names bare named with its table. A name after WHERE that is an
/// item's alias stays: which of the two it is, only the table's columns settle.
pub(super) fn joins_apart<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let mut made: Vec<(Ident<'a>, Vec<Ident<'a>>)> = Vec::new();
    let mut source = &query.from.source;
    while let Source::Join(join) = source {
        if let (Some(name), Source::Nested { query, .. }) = (join.right.alias, &join.right.source) {
            let columns = query.select.iter().filter_map(|item| item.alias);
            made.push((name, columns.collect()));
        }
        source = &join.left.source;
    }
    let Some(outer) = joined_name(&query.from.source).filter(|_| made.len() > 1) else {
        return Ok(());
    };
    let computed = |item: &&SelectItem<'a>| column_of(&item.expr, outer) != item.alias;
    let aliases = (query.select.iter().filter(computed)).filter_map(|item| item.alias);
    let aliases: Vec<_> = aliases.collect();
    let with_table = |expr: &mut Expr<'a>, aliases: &[Ident<'a>]| {
        visit_mut(expr, &mut |expr| {
            match *expr {
                Expr::Name(Name::Bare(column))
                    if !aliases.iter().any(|own| same_name(*own, column)) =>
                {
                    let own = made.iter().find(|(_, columns)| columns.contains(&column));
                    let table = own.map_or(outer, |(table, _)| *table);
                    *expr = Expr::Name(Name::Column { table, column });
                }
                _ => {}
            }
            true
        })
    };
    let rows = (query.select.iter_mut().map(|item| &mut item.expr)).chain(&mut query.where_);
    rows.for_each(|expr| with_table(expr, &[]));
    let keys = query.order_by.iter_mut().map(|item| &mut item.expr);
    let groups = query.group_by.iter_mut().chain(&mut query.having);
    (groups.chain(keys)).for_each(|expr| with_table(expr, &aliases));
    nest_join(query, names)
}

/// `query`, or the query in it that tests `x [NOT] IN` nested query `id`, joined to that query's
/// distinct values instead: for a set too large to list, and so not empty. A conjunct of WHERE is
/// a SEMI JOIN, or ANTI JOIN; a test elsewhere in a condition, whether a LEFT JOIN found `x`
/// ([`mark`]). `None` where it is read in no such place. A set that NOT IN tests must turn out to
/// have no NULL ([`excluded`]), where it would hold of no row. A query that reads a JOIN tests it in
/// one of the table it tests, nested there ([`nest_tested`]).
pub fn set_joined<'a>(query: &Written<'a>, id: usize) -> Option<Written<'a>> {
    let mut nested = query.clone();
    make_room(&mut nested, id);
    let mut query = match nest_tested(&mut nested, id) {
        Some(()) => nested,
        None => query.clone(),
    };
    join_set(&mut query, id).map(|()| query)
}

/// Numbers each nested query past `id` one more, for another right after it.
fn make_room(query: &mut Written<'_>, id: usize) {
    for (own, nested) in nested_mut(query) {
        if let Some(own) = own.filter(|own| **own > id) {
            *own += 1;
        }
        make_room(nested, id);
    }
}

/// `query`, or the query in it that reads a JOIN and in its WHERE tests one side's columns by IN of
/// nested query `id`, with that side a nested query, numbered next, of its rows that pass: the
/// columns that are read of it, under their own names, and the WHERE's conjuncts of it alone, but
/// for one that asks a query numbered later, which would run after its reader.
/// `None`, the query half rewritten, where there is none, or the JOIN keeps rows with that side's
/// columns NULL.
fn nest_tested<'a>(query: &mut Written<'a>, id: usize) -> Option<()> {
    let all = query.where_.clone().map_or_else(Vec::new, conjuncts);
    let Some(tested) = all.iter().find_map(|conjunct| tested_by(conjunct, id)) else {
        let mut nested = nested_mut(query).into_iter();
        return nested.find_map(|(_, nested)| nest_tested(nested, id));
    };
    let Source::Join(join) = &query.from.source else {
        return None;
    };
    let pads = join.kind.pads();
    let sides = [&join.left, &join.right].into_iter().zip(pads);
    let (at, name) = sides.enumerate().find_map(|(at, (side, padded))| {
        let name = side.name()?;
        (!padded && reads_only(&tested, &[name])).then_some((at, name))
    })?;
    let select = columns_read(query, name)?;
    let later = |expr: &Expr<'a>| match expr {
        Expr::Subquery(query) | Expr::InQuery { query, .. } | Expr::Exists { query, .. } => {
            query.id > id
        }
        _ => false,
    };
    let (own, rest) = all.into_iter().partition(|conjunct| {
        let tested = tested_by(conjunct, id);
        reads_only(tested.as_ref().unwrap_or(conjunct), &[name]) && !reads(conjunct, &later)
    });
    query.where_ = conjunction(rest);
    let Source::Join(join) = &mut query.from.source else {
        return None;
    };
    let side = if at == 0 {
        &mut join.left
    } else {
        &mut join.right
    };
    let source = std::mem::replace(&mut side.source, Source::OneRow);
    let mut rows = Written::plain(Vec::new(), source);
    (rows.select, rows.where_, rows.alias) = (select, conjunction(own), side.alias);
    side.source = Source::Nested {
        id: id + 1,
        query: Box::new(rows),
        columns: Vec::new(),
    };
    side.alias = Some(name);
    Some(())
}

/// `conjunct` with what it tests by IN of nested query `id` in place of that test, if it has one.
fn tested_by<'a>(conjunct: &Expr<'a>, id: usize) -> Option<Expr<'a>> {
    let mut tested = conjunct.clone();
    let mut found = false;
    visit_mut(&mut tested, &mut |expr| {
        let left = match expr {
            Expr::InQuery { left, query, .. } if query.id == id => Some((**left).clone()),
            _ => None,
        };
        found |= left.is_some();
        left.map(|left| *expr = left).is_none()
    });
    found.then_some(tested)
}

/// The columns of the side named `table` that `query`, of a JOIN, reads, as items that give them
/// their own names: `None` where it reads one named without its table, or a `*`.
fn columns_read<'a>(query: &Written<'a>, table: Ident<'a>) -> Option<Vec<SelectItem<'a>>> {
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    let star = |expr: &Expr<'a>| expr.is_star() || matches!(expr, Expr::StarOf { .. });
    if query.select.iter().any(|item| star(&item.expr)) {
        return None;
    }
    let mut columns: Vec<SelectItem<'a>> = Vec::new();
    let mut left = exprs(query);
    while let Some(expr) = left.pop() {
        match *expr {
            Expr::Name(Name::Column { table: of, column }) if same_name(of, table) => {
                let named =
                    |item: &SelectItem<'a>| item.alias.is_some_and(|own| same_name(own, column));
                if !columns.iter().any(named) {
                    let (expr, alias) = (expr.clone(), Some(column));
                    columns.push(SelectItem { expr, alias });
                }
            }
            Expr::Name(Name::Bare(name)) if !aliases.contains(&name) => return None,
            _ => left.extend(children(expr)),
        }
    }
    Some(columns)
}

/// Whether nested query `id` is a set that `query`, or a query in it, tests by NOT IN and reads by
/// a join ([`set_joined`]).
pub fn excluded(query: &Written<'_>, id: usize) -> bool {
    let missed = Expr::is_null(value());
    let set = match &query.from.source {
        Source::Join(join) => match &join.right.source {
            Source::Nested {
                id: own, columns, ..
            } if *own == id && *columns == [VALUE] => {
                join.kind == JoinKind::Anti || exprs(query).into_iter().any(|e| holds(e, &missed))
            }
            _ => false,
        },
        _ => false,
    };
    set || nested(query).into_iter().any(|nested| excluded(nested, id))
}

/// Whether `expr` is `part` or has it in it.
fn holds<'a>(expr: &Expr<'a>, part: &Expr<'a>) -> bool {
    expr == part || children(expr).into_iter().any(|child| holds(child, part))
}

/// A set's value, as the join with it reads it.
fn value<'a>() -> Expr<'a> {
    Expr::Name(Name::Column {
        table: BESIDE,
        column: VALUE,
    })
}

/// [`set_joined`], in place, the query half rewritten where it is not.
fn join_set(query: &mut Written<'_>, id: usize) -> Option<()> {
    let Some((kind, left, mut rows)) = take_conjunct(query, id).or_else(|| mark(query, id)) else {
        let mut nested = nested_mut(query).into_iter();
        return nested.find_map(|(_, nested)| join_set(nested, id));
    };
    if matches!(query.from.source, Source::Join(_) | Source::SetOp(_)) {
        return None;
    }
    let outer = query.name();
    if !grouped(&rows) && rows.limit.is_none() && rows.offset.is_none() {
        (rows.distinct, rows.order_by) = (true, Vec::new());
    }
    // A LEFT JOIN gives a row again for each it finds.
    let once = rows.distinct || matches!(&rows.group_by[..], [key] if *key == rows.select[0].expr);
    if kind == JoinKind::Left && !once {
        return None;
    }
    let on = Expr::compare(CmpOp::Eq, left, value());
    let source = Source::Nested {
        id,
        query: Box::new(rows),
        columns: vec![VALUE],
    };
    joined(
        query,
        outer.unwrap_or(READ),
        kind,
        (source, BESIDE),
        vec![on],
    );
    Some(())
}

/// Takes from `query`'s WHERE the conjunct that tests `x [NOT] IN` nested query `id`: the join it
/// is, `x`, and the set.
fn take_conjunct<'a>(
    query: &mut Written<'a>,
    id: usize,
) -> Option<(JoinKind, Expr<'a>, Written<'a>)> {
    let mut all = query.where_.clone().map_or_else(Vec::new, conjuncts);
    let found = |(at, conjunct)| Some((at, listed(conjunct, id)?));
    let (at, (left, set, kind)) = all.iter().enumerate().find_map(found)?;
    let (left, set) = (left.clone(), set.clone());
    // NOT IN holds of no NULL; `x IS NULL OR x NOT IN (...)`, as an ANTI JOIN, of each.
    if matches!(all.remove(at), Expr::InQuery { negated: true, .. }) {
        all.push(Expr::not_null(left.clone()));
    }
    query.where_ = conjunction(all);
    Some((kind, left, set))
}

/// Puts in place of `x [NOT] IN` nested query `id`, in a condition of `query`'s, whether a LEFT
/// JOIN with the set found `x`: that join, `x`, and the set. Conditions are WHERE's and a CASE's
/// WHENs, which take NULL as false, so that only where the test is true matters.
fn mark<'a>(query: &mut Written<'a>, id: usize) -> Option<(JoinKind, Expr<'a>, Written<'a>)> {
    let mut found = (query.where_.as_mut()).and_then(|condition| mark_in(condition, id));
    visit_all(query, &mut |expr| {
        if let (None, Expr::Case { branches, .. }) = (&found, expr) {
            found = (branches.iter_mut()).find_map(|(when, _)| mark_in(when, id));
        }
        found.is_none()
    });
    found.map(|(left, set)| (JoinKind::Left, left, set))
}

/// [`mark`], of one condition: `x` and the set.
fn mark_in<'a>(condition: &mut Expr<'a>, id: usize) -> Option<(Expr<'a>, Written<'a>)> {
    match condition {
        Expr::And(left, right) | Expr::Or(left, right) => {
            mark_in(left, id).or_else(|| mark_in(right, id))
        }
        Expr::InQuery {
            left,
            query,
            negated,
        } if query.id == id => {
            let (left, set) = ((**left).clone(), (*query.query).clone());
            *condition = match negated {
                false => Expr::not_null(value()),
                true => Expr::And(
                    Box::new(Expr::not_null(left.clone())),
                    Box::new(Expr::is_null(value())),
                ),
            };
            Some((left, set))
        }
        _ => None,
    }
}

/// What `conjunct` tests by IN of nested query `id`, that query, and the join it is.
fn listed<'e, 'a>(
    conjunct: &'e Expr<'a>,
    id: usize,
) -> Option<(&'e Expr<'a>, &'e Written<'a>, JoinKind)> {
    match conjunct {
        Expr::InQuery {
            left,
            query,
            negated,
        } if query.id == id => {
            let kind = match negated {
                false => JoinKind::Semi,
                true => JoinKind::Anti,
            };
            Some((left, &query.query, kind))
        }
        Expr::Or(null, set) => match (&**null, listed(set, id)?) {
            (
                Expr::IsNull {
                    left,
                    negated: false,
                },
                (tested, set, JoinKind::Anti),
            ) if **left == *tested => Some((tested, set, JoinKind::Anti)),
            _ => None,
        },
        _ => None,
    }
}

/// Each of `of_outer`, expressions of the outer query, equated with that of `keys`, of a
/// subquery's rows named `beside`, in its place: the SELECT items that name `keys`, and the ON's
/// conjuncts.
fn equated<'a>(
    of_outer: &[Expr<'a>],
    keys: Vec<Expr<'a>>,
    beside: Ident<'a>,
    names: &'a Names,
) -> (Vec<SelectItem<'a>>, Vec<Expr<'a>>) {
    let mut selected = Vec::with_capacity(keys.len());
    let on = (of_outer.iter().zip(&keys))
        .map(|(own, key)| {
            Expr::compare(
                CmpOp::Eq,
                own.clone(),
                beside_column(key, &mut selected, beside, names),
            )
        })
        .collect();
    (selected, on)
}

/// `expr`, of a subquery's rows, as the join reads it: the item of `selected` that names it, which
/// gains one where none does.
fn beside_column<'a>(
    expr: &Expr<'a>,
    selected: &mut Vec<SelectItem<'a>>,
    beside: Ident<'a>,
    names: &'a Names,
) -> Expr<'a> {
    let named = selected.iter().find(|item| item.expr == *expr);
    let column = named.and_then(|item| item.alias).unwrap_or_else(|| {
        let name = names.made_up(Stem::Key, selected.len());
        selected.push(SelectItem {
            expr: expr.clone(),
            alias: Some(name),
        });
        name
    });
    Expr::Name(Name::Column {
        table: beside,
        column,
    })
}

/// `query`, which names what it reads `outer`, reading it joined to `rows`, under their name, on
/// `on` instead: the joins it has already, if it has.
fn joined<'a>(
    query: &mut Written<'a>,
    outer: Ident<'a>,
    kind: JoinKind,
    (rows, beside): (Source<'a>, Ident<'a>),
    on: Vec<Expr<'a>>,
) {
    let source = std::mem::replace(&mut query.from.source, Source::OneRow);
    let alias = (!matches!(source, Source::Join(_))).then_some(outer);
    query.from.source = Source::Join(Box::new(Join {
        using: Vec::new(),
        kind,
        left: Joined { source, alias },
        right: Joined {
            source: rows,
            alias: Some(beside),
        },
        on: conjunction(on),
        swapped: false,
        looked_up: false,
    }));
    query.alias = None;
}

/// What the next join made of `query` here names the rows it reads.
fn next_name<'a>(query: &Written<'a>, names: &'a Names) -> Ident<'a> {
    let mut joins = 0;
    let mut source = &query.from.source;
    while let Source::Join(join) = source {
        (joins, source) = (joins + 1, &join.left.source);
    }
    match joins {
        0 => BESIDE,
        joins => names.made_up(Stem::Subquery, joins),
    }
}

/// What a query that reads `source` names it: its own name, or where it is joined here
/// ([`joined`]), the one it had before.
fn joined_name<'a>(source: &Source<'a>) -> Option<Ident<'a>> {
    match source {
        Source::Join(join) => match &join.left.source {
            Source::Join(_) => joined_name(&join.left.source),
            _ => join.left.alias.filter(|_| join.right.alias == Some(BESIDE)),
        },
        source => source.name(),
    }
}

#[cfg(test)]
mod tests;
