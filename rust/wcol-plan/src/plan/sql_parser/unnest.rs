//! A query as written, rewritten as what planning runs, by each rewrite in turn ([`rewrite`]).
//! A QUALIFY becomes the WHERE of a reader ([`super::kept_rows`]). Windows over groups or inside expressions are nested apart ([`super::split`], [`super::lift`]).
//! GROUPING SETS, ROLLUP and CUBE become a UNION ALL of groups ([`super::grouping_sets`]).
//! Joins, INTERSECT, EXCEPT, EXISTS, IN and correlated subqueries ([`super::scalar`]) become
//! fusion ([`super::fuse`]) where the queries they combine group one source by the keys they are
//! combined on. Otherwise a join stays, for a hash join to run, and a correlated subquery becomes
//! one ([`super::beside`]) or a rank ([`super::ranks`]). The operands of a UNION, and of an
//! INTERSECT or EXCEPT not fused, write one table ([`super::union`]), and a constant beside keys is
//! one more ([`super::constants`]). A pure rewrite of the syntax tree, before [`super::inline`]. A
//! WITH query no longer read is dropped, so that no step runs it, and the nested queries are
//! numbered again, as the parser numbers them, which is the order their steps run in. A rank whose
//! reader keeps only the first rows is then told so ([`super::cut`]).

use super::beside::{exists_joins, joins_apart};
use super::constants::constant_keys;
use super::cut::cut_ranks;
use super::fuse::{
    conjunction, conjuncts, fuse, names_key, null_where_absent, Branch, Keep, Nulls,
};
use super::grouping_sets::grouping_sets;
use super::inline::grouped;
use super::kept_rows::kept_rows;
use super::lift::lift;
use super::lower::same_name;
use super::nest_join::{nest_join, rows_apart};
use super::one_row::one_row;
use super::over_groups::expressions_apart;
use super::plan::output_name;
use super::quantiles::quantiles_counted;
use super::ranks::ranks;
use super::scalar::{extremes, groups_apart, scalars, sets_as_exists};
use super::split::split;
use super::union::{each_once, sides, union, unwrap};
use super::walk::{children, nested_mut, visit_all, visit_mut};
use super::{
    Expr, Ident, Join, JoinKind, Joined, Names, OrderItem, PlanError, Query, SelectItem, SetOpKind,
    Source, Subquery, Written,
};
use wcol_predicate::CmpOp;

/// The WITH queries in scope, by name, each rewritten: `None` for one that names its columns,
/// which no rewrite reads through.
pub(super) type Ctes<'a> = Vec<(Ident<'a>, Option<Written<'a>>)>;

/// `query` with its windows nested apart, and each join, set operation, EXISTS, IN and correlated
/// subquery fused where it can be, else joined or refused, its expressions over groups that the
/// finaliser does not compute apart from them, a constant beside its keys one of them, and its
/// ranks cut to what their readers keep; the names of the columns it makes up kept in `names`.
pub fn unnest<'a>(mut query: Written<'a>, names: &'a Names) -> Result<Written<'a>, PlanError> {
    rewrite(&mut query, &Vec::new(), names)?;
    quantiles_counted(&mut query, names)?;
    expressions_apart(&mut query, names);
    constant_keys(&mut query);
    loop {
        let mut read = Vec::new();
        names_read(&mut query, &mut read);
        if !prune(&mut query, &read) {
            break;
        }
    }
    renumber(&mut query, &mut 0);
    cut_ranks(&mut query);
    Ok(query)
}

/// [`unnest`] of `query`, `outer` the WITH queries around it: its windows and its groups'
/// subqueries nested apart, then the queries nested in it rewritten, those just made too, which
/// the rest read.
fn rewrite<'a>(
    query: &mut Written<'a>,
    outer: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    if let Some(reader) = kept_rows(query, names)? {
        *query = reader;
    }
    rows_apart(query, names)?;
    one_row(query, outer, names)?;
    for apart in [split, lift, groups_apart] {
        if let Some(apart) = apart(query, names) {
            *query = apart;
        }
    }
    grouping_sets(query, names)?;
    nest_join(query, names)?;
    // A WITH query sees those before it, and the rest of `query` sees them all.
    let with = query.from.with.iter();
    let declared: Vec<_> = with.map(|cte| (cte.name, cte.columns.is_empty())).collect();
    let mut ctes = outer.clone();
    for (at, (_, nested)) in nested_mut(query).into_iter().enumerate() {
        rewrite(nested, &ctes, names)?;
        if let Some(&(name, plain)) = declared.get(at) {
            ctes.push((name, plain.then(|| nested.clone())));
        }
    }
    union(query, &ctes, names)?;
    set_operation(query, &ctes, names)?;
    join(query, &ctes, names);
    sets_as_exists(query);
    extremes(query);
    semi_join(query, &ctes)?;
    exists_to_in(query, &ctes)?;
    ranks(query, &ctes, names);
    scalars(query, &ctes, names)?;
    exists_joins(query, names)?;
    joins_apart(query, names)
}

/// `SELECT * FROM (left op right)` of an INTERSECT or EXCEPT, fused where its operands are grouped
/// queries of one source that select their keys alike, else the groups of a UNION ALL ([`sides`]).
fn set_operation<'a>(
    query: &mut Written<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let Source::SetOp(set_op) = &mut query.from.source else {
        return Ok(());
    };
    let keep = match set_op.op {
        SetOpKind::Intersect => Keep::Present,
        SetOpKind::Except => Keep::Absent,
        SetOpKind::Union | SetOpKind::UnionAll => return Ok(()),
    };
    for operand in &mut set_op.operands {
        unwrap(&mut operand.query);
    }
    let branch = |operand: &Subquery<'a>| {
        let rows = || Branch::of(each_once(&operand.query)?);
        branch_through(&operand.query, ctes).or_else(rows)
    };
    // Both select their keys, alike.
    let alike = |(left, right): &(Branch<'a>, Branch<'a>)| {
        let selected = |branch: &Branch<'a>| -> Vec<Expr<'a>> {
            branch.select.iter().map(|item| item.expr.clone()).collect()
        };
        let (keys, other) = (selected(left), selected(right));
        keys == other && covers(&keys, left) && covers(&other, right)
    };
    let branches = match set_op.operands.as_slice() {
        [left, right] => branch(left).zip(branch(right)),
        _ => None,
    };
    let fused = (branches.filter(alike))
        .and_then(|(left, right)| fuse(vec![(left, Keep::Present), (right, keep)], Nulls::Equal));
    let Some((fused, _)) = fused else {
        return sides(query, ctes, names);
    };
    // The set operation's own clauses, its WITH, ORDER BY and LIMIT, stay.
    (query.select, query.from.source) = (fused.select, fused.from.source);
    (query.where_, query.group_by, query.having) = (fused.where_, fused.group_by, fused.having);
    Ok(())
}

/// A JOIN of rows to a query of one key ([`key_join`]), or an INNER or LEFT JOIN of two grouped
/// queries of one source on their keys ([`fused_join`]), rewritten, its reader's columns keeping
/// the names it gives them. Any other JOIN stays, for a hash join to run
/// ([`crate::plan::join_plan`]).
fn join<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>, names: &'a Names) {
    let Source::Join(join) = &query.from.source else {
        return;
    };
    if query.select.iter().any(|item| item.expr.is_star()) {
        return;
    }
    let mut reader = query.clone();
    keep_names(&mut reader.select, names);
    if key_join(&mut reader, join, ctes) || fused_join(&mut reader, join, ctes, names) {
        *query = reader;
    }
}

/// An INNER or LEFT JOIN of two grouped queries of one source on their keys, fused as a derived
/// table `query`, its reader, reads, each of their columns named `#0`, `#1`... in `names`;
/// whether it was one, `query` left half rewritten where not.
fn fused_join<'a>(
    query: &mut Written<'a>,
    join: &Join<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> bool {
    let keep = match join.kind {
        JoinKind::Inner => Keep::Present,
        JoinKind::Left => Keep::Either,
        // A NULL key's groups match no other's, where a fused group has one row.
        JoinKind::Full | JoinKind::Semi | JoinKind::Anti => return false,
    };
    /// A joined side's name and branch.
    fn side<'a>(joined: &Joined<'a>, ctes: &Ctes<'a>) -> Option<(Ident<'a>, Branch<'a>)> {
        let name = joined.alias.or(source_name(&joined.source))?;
        Some((name, branch_read(&joined.source, ctes)?))
    }
    let (Some((left_name, left)), Some((right_name, mut right))) =
        (side(&join.left, ctes), side(&join.right, ctes))
    else {
        return false;
    };
    // Each ON conjunct equates a key of one side with the same key of the other.
    let key =
        |expr: &Expr<'a>, name, branch: &Branch<'a>| output_expr(branch, column_of(expr, name)?);
    let equated = |conjunct: Expr<'a>| {
        let Expr::Compare {
            op: CmpOp::Eq,
            left: a,
            right: b,
        } = conjunct
        else {
            return None;
        };
        let pair =
            |a: &Expr<'a>, b: &Expr<'a>| key(a, left_name, &left).zip(key(b, right_name, &right));
        let (l, r) = pair(&a, &b).or_else(|| pair(&b, &a))?;
        (l == r).then_some(l)
    };
    let on = join.on.clone().map(conjuncts);
    let keys = on.and_then(|on| on.into_iter().map(equated).collect::<Option<Vec<_>>>());
    let keyed = keys.is_some_and(|keys| covers(&keys, &left) && covers(&keys, &right));
    // What the reader may read: of a LEFT JOIN's right side, what is NULL where it has no row, and
    // its keys if it has one for each of the left's, but for a NULL key's.
    let of_left = |conjunct| left.filter.contains(conjunct);
    let matched = right.filter.iter().all(of_left);
    let given = right.select.iter_mut().map(|SelectItem { expr, .. }| {
        keep == Keep::Present || null_where_absent(expr) || matched && right.keys.contains(expr)
    });
    let given = [vec![true; left.select.len()], given.collect()];
    let parts = vec![(left, Keep::Present), (right, keep)];
    let Some((mut fused, selects)) = keyed.then(|| fuse(parts, Nulls::Unmatched)).flatten() else {
        return false;
    };
    let mut renamed = Vec::new();
    let mut select = Vec::new();
    let sides = [left_name, right_name].into_iter().zip(selects);
    for ((side, items), given) in sides.zip(given) {
        for (item, given) in items.into_iter().zip(given) {
            let joined = names.add(format!("#{}", select.len()));
            renamed.push((side, item.name(), given.then_some(joined)));
            select.push(SelectItem {
                expr: item.expr,
                alias: Some(joined),
            });
        }
    }
    (fused.select, fused.order_by) = (select, Vec::new());
    let reads_given = rename_joined(query, &renamed);
    (query.from.source, query.alias) = (derived(fused), None);
    reads_given
}

/// `query`'s names of a joined side's columns, `names` each side's name, the column's and its
/// name in the fused join, `None` of one the join does not give; whether it gives each `query`
/// reads. A name no one side's column answers to is left as written, for planning to refuse, or
/// to read as an alias.
fn rename_joined<'a>(
    query: &mut Written<'a>,
    names: &[(Ident<'a>, Option<Ident<'a>>, Option<Ident<'a>>)],
) -> bool {
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    let not_keys = (aliases.iter().copied()).filter(|alias| !names_key(&query.group_by, *alias));
    let not_keys: Vec<_> = not_keys.collect();
    let mut given = true;
    let mut rename = |expr: &mut Expr<'a>, aliases: &[Ident<'a>]| {
        visit_mut(expr, &mut |expr| {
            let (table, column) = match *expr {
                Expr::Qualified { table, column } => (Some(table), column),
                Expr::Ident(column) if !aliases.iter().any(|a| same_name(*a, column)) => {
                    (None, column)
                }
                _ => return true,
            };
            let mut found = names.iter().filter(|(side, own, _)| {
                own.is_some_and(|own| same_name(own, column))
                    && table.is_none_or(|table| same_name(table, *side))
            });
            match (found.next(), found.next()) {
                (Some((.., Some(joined))), None) => *expr = Expr::Ident(*joined),
                (Some((.., None)), None) => given = false,
                _ => {}
            }
            false
        })
    };
    let plain = (query.select.iter_mut().map(|item| &mut item.expr))
        .chain(&mut query.where_)
        .chain(&mut query.group_by);
    plain.for_each(|expr| rename(expr, &[]));
    // HAVING, but for a group key and what it aggregates, and a name that is an ORDER BY key
    // name an alias before a column.
    if let Some(having) = &mut query.having {
        visit_mut(having, &mut |expr| {
            let aggregate = matches!(expr, Expr::Agg { .. });
            if aggregate {
                rename(expr, &[]);
            }
            !aggregate
        });
        rename(having, &not_keys);
    }
    for OrderItem { expr, .. } in &mut query.order_by {
        let key = matches!(expr, Expr::Ident(_));
        rename(expr, if key { &aliases } else { &[] });
    }
    given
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

/// A semi-join of `query`'s WHERE ([`Semi`]) fused with `query`, where it groups by those
/// columns, else with the grouped query it reads, where that one does and selects them.
fn semi_join<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>) -> Result<(), PlanError> {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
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
        let own = Branch::of(uncut).map(|left| (left, false));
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
    let own = inner.alias.or(source_name(&inner.from.source));
    match *expr {
        Expr::Qualified { table, column }
            if same_name(table, outer) && !own.is_some_and(|own| same_name(own, table)) =>
        {
            Some(column)
        }
        _ => None,
    }
}

/// [`correlate`] of an EXISTS's query. A clause by which the query has other rows than those its
/// WHERE keeps is refused.
fn exists_on<'a>(inner: &Written<'a>, outer: Ident<'a>) -> Result<Correlated<'a>, PlanError> {
    if inner.distinct || grouped(inner) {
        return Err(PlanError::Unsupported(
            "an EXISTS of a query that groups or aggregates",
        ));
    }
    if inner.offset.is_some_and(|rows| rows > 0) || inner.limit == Some(0) {
        return Err(PlanError::Unsupported("an EXISTS with OFFSET or LIMIT 0"));
    }
    Ok(correlate(inner, outer))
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
        let name = inner.alias.or(source_name(&inner.from.source))?;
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

/// An INNER JOIN of rows, not grouped, to a query unique on the one key it selects, rewritten as
/// those rows kept by IN of that query, its key read as the rows'; whether it was one.
fn key_join<'a>(query: &mut Written<'a>, join: &Join<'a>, ctes: &Ctes<'a>) -> bool {
    let Some(Expr::Compare {
        op: CmpOp::Eq,
        left: a,
        right: b,
    }) = &join.on
    else {
        return false;
    };
    let sides = [(&join.left, &join.right), (&join.right, &join.left)];
    let found = sides.into_iter().find_map(|(rows, side)| {
        let rows_name = rows.alias.or(source_name(&rows.source))?;
        let name = side.alias.or(source_name(&side.source))?;
        let read = resolve(&side.source, ctes)?;
        let [item] = read.select.as_slice() else {
            return None;
        };
        let grouped_rows = branch_read(&rows.source, ctes).is_some();
        let unique = read.group_by == [item.expr.clone()] && !grouped_rows;
        let column = item
            .name()
            .filter(|_| unique && join.kind == JoinKind::Inner)?;
        let is_key = move |expr: &Expr<'a>| {
            matches!(*expr, Expr::Qualified { table, column: own }
                if same_name(table, name) && same_name(own, column))
        };
        let pairs = [(a, b), (b, a)].into_iter();
        let (_, key) = pairs
            .into_iter()
            .find(|(own, key)| is_key(own) && column_of(key, rows_name).is_some())?;
        let mut keys = Written::plain(vec![Expr::Ident(column)], side.source.clone());
        keys.alias = side.alias;
        Some((rows.clone(), (**key).clone(), keys, is_key))
    });
    let Some((rows, key, keys, is_key)) = found else {
        return false;
    };
    visit_all(query, &mut |expr| {
        let own = is_key(expr);
        if own {
            *expr = key.clone();
        }
        !own
    });
    let filter = Expr::InQuery {
        left: Box::new(key),
        query: Subquery {
            id: 0,
            query: Box::new(keys),
        },
        negated: false,
    };
    let others = query.where_.take().map_or_else(Vec::new, conjuncts);
    query.where_ = conjunction([vec![filter], others].concat());
    (query.from.source, query.alias) = (rows.source, rows.alias);
    true
}

/// Each `[NOT] EXISTS` left in `query`'s WHERE, correlated on one equality alone, as IN of the
/// keys its rows have: where it and `query` read one table, only those `query`'s rows have too,
/// fused ([`reduced`]). NOT EXISTS keeps a NULL key, which NOT IN would not.
fn exists_to_in<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>) -> Result<(), PlanError> {
    let Some(outer) = query.alias.or(source_name(&query.from.source)) else {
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
        let not_null = Expr::IsNull {
            left: Box::new(key.clone()),
            negated: true,
        };
        let keys = reduced(query, &plain_filter, &left, &inner, key, ctes).unwrap_or_else(|| {
            let mut keys = grouped_by(inner, key.clone());
            keys.where_ =
                conjunction([keys.where_.take().into_iter().collect(), vec![not_null]].concat());
            keys
        });
        let filter = Expr::InQuery {
            left: Box::new(left.clone()),
            query: Subquery {
                id: 0,
                query: Box::new(keys),
            },
            negated,
        };
        let null = Expr::IsNull {
            left: Box::new(left),
            negated: false,
        };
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

/// Whether `expr` holds a query of its own.
pub(super) fn nests(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Subquery(_) | Expr::InQuery { .. } | Expr::Exists { .. }
    )
}

/// Each item of `select` but a `*` under the name its column has as written, whatever its
/// expression becomes.
pub(super) fn keep_names<'a>(select: &mut [SelectItem<'a>], names: &'a Names) {
    for item in select.iter_mut().filter(|item| !item.expr.is_star()) {
        let name = item.name();
        item.alias = name.or_else(|| Some(names.add(output_name(&item.expr))));
    }
}

/// `query` as a derived table, numbered as [`renumber`] numbers it.
pub(super) fn derived(query: Written<'_>) -> Source<'_> {
    Source::Nested {
        id: 0,
        query: Box::new(query),
        columns: Vec::new(),
    }
}

/// `query` as a branch: itself, or the columns it selects by name of the grouped query it reads,
/// in no order, as fusion reads them as a set.
fn branch_through<'a>(query: &Written<'a>, ctes: &Ctes<'a>) -> Option<Branch<'a>> {
    if let Some(branch) = Branch::of(query.clone()) {
        return Some(branch);
    }
    let Query {
        distinct,
        select,
        from,
        alias,
        where_,
        group_by,
        sets: _,
        having,
        qualify,
        order_by: _,
        offset,
        limit,
    } = query;
    let clauses = where_.is_some() || !group_by.is_empty() || having.is_some() || qualify.is_some();
    let cut = limit.is_some() || offset.is_some();
    if clauses || cut || *distinct || !from.with.is_empty() {
        return None;
    }
    let mut branch = branch_read(&from.source, ctes)?;
    let name = alias.or(source_name(&from.source))?;
    let select = (select.iter())
        .map(|item| {
            let column = column_of(&item.expr, name)?;
            let expr = output_expr(&branch, column)?;
            let renamed = expr != Expr::Ident(column);
            Some(SelectItem {
                alias: item.alias.or(renamed.then_some(column)),
                expr,
            })
        })
        .collect::<Option<_>>()?;
    (branch.select, branch.order_by) = (select, Vec::new());
    Some(branch)
}

/// Whether `keys` are `branch`'s group keys, each once.
pub(super) fn covers<'a>(keys: &[Expr<'a>], branch: &Branch<'a>) -> bool {
    keys.len() == branch.keys.len() && branch.keys.iter().all(|key| keys.contains(key))
}

/// The query `source` reads, a WITH query or a derived table, which names no columns of its own.
pub(super) fn resolve<'s, 'a>(
    source: &'s Source<'a>,
    ctes: &'s Ctes<'a>,
) -> Option<&'s Written<'a>> {
    match source {
        Source::Named(name) => {
            let at = ctes.iter().rposition(|(cte, _)| same_name(*cte, *name))?;
            ctes[at].1.as_ref()
        }
        Source::Nested { query, columns, .. } if columns.is_empty() => Some(query),
        _ => None,
    }
}

/// The query `source` reads as a branch, for its reader to read in its place: `None` where the
/// branch's own source would be another there ([`hidden`]).
fn branch_read<'a>(source: &Source<'a>, ctes: &Ctes<'a>) -> Option<Branch<'a>> {
    let branch = Branch::of(resolve(source, ctes)?.clone())?;
    (!hidden(source, ctes)).then_some(branch)
}

/// Whether `source` is a WITH query that reads a name no longer what it was there: its own, or
/// that of a WITH query after it.
pub(super) fn hidden<'a>(source: &Source<'a>, ctes: &Ctes<'a>) -> bool {
    let read = resolve(source, ctes).and_then(|query| source_name(&query.from.source));
    let Some((name, read)) = source_name(source).zip(read) else {
        return false;
    };
    let mut after = (ctes.iter().rev()).take_while(|(cte, _)| !same_name(*cte, name));
    same_name(name, read) || after.any(|(cte, _)| same_name(*cte, read))
}

/// What a source is named when it has no alias: a table's or WITH query's name.
pub(super) fn source_name<'a>(source: &Source<'a>) -> Option<Ident<'a>> {
    match source {
        Source::Named(name) => Some(*name),
        _ => None,
    }
}

/// The column `expr` names, unqualified or qualified by `table`.
pub(super) fn column_of<'a>(expr: &Expr<'a>, table: Ident<'a>) -> Option<Ident<'a>> {
    match *expr {
        Expr::Ident(column) => Some(column),
        Expr::Qualified { table: own, column } if same_name(own, table) => Some(column),
        _ => None,
    }
}

/// The expression `branch` selects as `column`.
pub(super) fn output_expr<'a>(branch: &Branch<'a>, column: Ident<'a>) -> Option<Expr<'a>> {
    let named = |item: &&SelectItem<'a>| item.name().is_some_and(|own| same_name(own, column));
    branch
        .select
        .iter()
        .find(named)
        .map(|item| item.expr.clone())
}

/// Whether `expr`, or any expression in it, is one `found` finds.
pub(super) fn reads<'a>(expr: &Expr<'a>, found: &impl Fn(&Expr<'a>) -> bool) -> bool {
    found(expr) || (children(expr).into_iter()).any(|child| reads(child, found))
}

/// The names of the tables and WITH queries `query`, and each query in it, reads.
fn names_read<'a>(query: &mut Written<'a>, names: &mut Vec<Ident<'a>>) {
    names.extend(source_name(&query.from.source));
    if let Source::Join(join) = &query.from.source {
        names.extend(source_name(&join.left.source));
        names.extend(source_name(&join.right.source));
    }
    for (_, nested) in nested_mut(query) {
        names_read(nested, names);
    }
}

/// Drops each WITH query of `query`, or of a query in it, that none of `read` names; whether
/// any was.
fn prune<'a>(query: &mut Written<'a>, read: &[Ident<'a>]) -> bool {
    let before = query.from.with.len();
    (query.from.with).retain(|cte| read.iter().any(|name| same_name(*name, cte.name)));
    let mut pruned = query.from.with.len() < before;
    for (_, nested) in nested_mut(query) {
        pruned |= prune(nested, read);
    }
    pruned
}

/// Numbers the queries nested in `query` from `next` on, each after those in it, in the order
/// the parser closes them; a set operation's operands, whose rows are one table, one after
/// another, after all those in them.
fn renumber(query: &mut Written<'_>, next: &mut usize) {
    for (id, nested) in nested_mut(query) {
        renumber(nested, next);
        if let Some(id) = id {
            *id = *next;
            *next += 1;
        }
    }
    if let Source::SetOp(set_op) = &mut query.from.source {
        for operand in &mut set_op.operands {
            operand.id = *next;
            *next += 1;
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
