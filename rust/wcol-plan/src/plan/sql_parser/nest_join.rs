//! A JOIN of a JOIN as a JOIN of a query: the JOIN that is a side of another becomes a query
//! nested there, and so on inward, so a JOIN joins two tables or queries, and a job runs an inner
//! one as a step before; so does the side that a JOIN looks up, of the columns read of it alone; and
//! a JOIN whose rows a subquery reads, as a query nested there.

use super::fuse::{conjunction, conjuncts};
use super::lower::same_name;
use super::unnest::{derived, keep_names, reads};
use super::walk::{children, exprs, exprs_mut, nested, visit_mut};
use super::{
    Expr, Ident, Join, JoinKind, Joined, Name, Names, PlanError, Query, SelectItem, Source, Stem,
    Written,
};
use wcol_predicate::CmpOp;

/// Why a JOIN is refused that no hash join runs.
pub(crate) const UNEQUATED: &str =
    "a JOIN but on an equality of a column of each side, or a CROSS JOIN \
                                    but with one, or with a query of one row";

/// `query`'s FROM, where it is a JOIN of a JOIN, or of two, with each such side a nested query, of
/// each column of its tables that `query` reads, all named by `names`, as `#j0`. A conjunct of the
/// WHERE that reads those tables alone goes into it, unless the outer JOIN keeps rows with that
/// side's columns NULL: an IN too, whose query reads none around it.
///
/// [`super::qualify`] has named each column of a JOIN as written with its table. A name still
/// without one may be a column's or an alias's, so it is refused, but for an ORDER BY key that is
/// an alias, which it names first.
pub(super) fn nest_join<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let Query {
        select,
        from,
        where_,
        group_by,
        having,
        order_by,
        ..
    } = query;
    let Source::Join(join) = &mut from.source else {
        return Ok(());
    };
    let Join {
        kind,
        left,
        right,
        on,
        using: _,
        swapped: _,
        looked_up,
    } = &mut **join;
    let sides = [left, right];
    let is_apart = [false, *looked_up];
    let nests = |at: &usize| match sides[*at].source {
        Source::Join(_) => true,
        Source::Nested { .. } => false,
        _ => is_apart[*at],
    };
    let Some(at) = (0..2).find(nests) else {
        return Ok(());
    };
    let inner = tables(&*sides[at]);
    let all = [&inner[..], &tables(&*sides[1 - at])].concat();
    let twice = |(at, name): (usize, &Ident<'a>)| all[..at].iter().any(|n| same_name(*n, *name));
    if all.iter().enumerate().any(twice) {
        return Err(PlanError::Invalid("two tables of one name in a JOIN"));
    }

    let (own, rest): (Vec<_>, Vec<_>) = (where_.take().map_or_else(Vec::new, conjuncts))
        .into_iter()
        .partition(|conjunct| !kind.pads()[at] && asks_only(conjunct, &inner));
    *where_ = conjunction(rest);

    let nested = names.fresh(Stem::Join);
    let aliases: Vec<_> = select.iter().filter_map(|item| item.alias).collect();
    let aliased =
        |expr: &Expr<'a>| matches!(expr, Expr::Name(Name::Bare(name)) if named(*name, &aliases));
    keep_names(select, names);
    let exprs = (select.iter_mut().map(|item| &mut item.expr))
        .chain(on)
        .chain(where_)
        .chain(group_by)
        .chain(having)
        .chain((order_by.iter_mut().map(|item| &mut item.expr)).filter(|expr| !aliased(expr)));
    let columns = read_of(exprs, &inner, nested, names)?;
    if columns.is_empty() {
        return Err(PlanError::Unsupported("a JOIN on no column of a JOIN"));
    }
    let [left, right] = sides;
    let side = if at == 0 { left } else { right };
    let source = std::mem::replace(&mut side.source, Source::OneRow);
    let mut apart = Written::plain(Vec::new(), source);
    (apart.select, apart.where_) = (columns, conjunction(own));
    apart.alias = side.alias;
    nest_join(&mut apart, names)?;
    (side.source, side.alias) = (derived(apart), Some(nested));
    // The other side may be a JOIN too.
    nest_join(query, names)
}

/// Whether [`nest_join`] has every name in `query`, a JOIN's, that it needs to nest a side of it.
pub(super) fn names_tables(query: &Written<'_>) -> bool {
    let aliases: Vec<_> = (query.select.iter())
        .filter_map(|item| item.alias)
        .collect();
    let is_bare = |expr: &Expr<'_>| reads(expr, &|expr| matches!(expr, Expr::Name(Name::Bare(_))));
    let keys = (query.order_by.iter().map(|item| &item.expr))
        .filter(|expr| !matches!(expr, Expr::Name(Name::Bare(name)) if named(*name, &aliases)));
    !(query.select.iter().map(|item| &item.expr))
        .chain(&query.where_)
        .chain(&query.group_by)
        .chain(&query.having)
        .chain(keys)
        .any(is_bare)
}

/// Refuses a JOIN of a JOIN's rows, in `query` or a query in it, on no equality of its two sides:
/// no hash join runs it, which planning it finds once steps wrote those rows. A name without a
/// table may be of either side, and a `<>` negated is an equality.
pub(super) fn check_equated<'a>(query: &Written<'a>) -> Result<(), PlanError> {
    if let Source::Join(join) = &query.from.source {
        let sides = [&join.left, &join.right];
        let joins = |side: &Joined<'a>| match &side.source {
            Source::Nested { query, .. } => matches!(query.from.source, Source::Join(_)),
            _ => false,
        };
        let equality = |expr: &Expr<'a>| {
            let equates = matches!(
                expr,
                Expr::Distinct { .. }
                    | Expr::In { .. }
                    | Expr::Compare {
                        op: CmpOp::Eq | CmpOp::NotEq,
                        ..
                    }
            );
            let of = |side: &Joined<'a>| {
                reads(expr, &|expr| match expr {
                    Expr::Name(Name::Bare(_)) => true,
                    Expr::Name(Name::Column { table, .. }) => named(*table, &tables(side)),
                    _ => false,
                })
            };
            equates && sides.into_iter().all(of)
        };
        let wheres = (query.where_.iter()).filter(|_| join.kind == JoinKind::Inner);
        let mut on = join.on.iter().chain(wheres);
        if sides.into_iter().any(joins) && !on.any(|on| reads(on, &equality)) {
            return Err(PlanError::Unsupported(UNEQUATED));
        }
    }
    nested(query).into_iter().try_for_each(check_equated)
}

/// `query`, where it reads a JOIN and a subquery in it reads the JOIN's tables, or is an EXISTS,
/// reading one nested query instead, of the JOIN's rows its plain conjuncts keep: what rewrites a
/// subquery then has one source to join it to. A `*` names no columns to nest, so it stays.
pub(super) fn rows_apart<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let star = query.select.iter().any(|item| item.expr == Expr::Star);
    if star || !matches!(query.from.source, Source::Join(_)) {
        return Ok(());
    }
    let inner = tables_of(&query.from.source, query.alias);
    let clauses = (query.select.iter().map(|item| &item.expr))
        .chain(&query.where_)
        .chain(&query.having)
        .chain(query.order_by.iter().map(|item| &item.expr));
    if !clauses.into_iter().any(|expr| nests_reader(expr, &inner)) {
        return Ok(());
    }
    let (own, rest): (Vec<_>, Vec<_>) = (query.where_.take().map_or_else(Vec::new, conjuncts))
        .into_iter()
        .partition(|conjunct| asks_only(conjunct, &inner));
    query.where_ = conjunction(rest);
    let source = std::mem::replace(&mut query.from.source, Source::OneRow);

    // A query in this one may nest its own rows so, and read these.
    let nested = names.fresh(Stem::Apart);
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    let aliased =
        |expr: &Expr<'a>| matches!(expr, Expr::Name(Name::Bare(name)) if named(*name, &aliases));
    keep_names(&mut query.select, names);
    let exprs = exprs_mut(query).into_iter().filter(|expr| !aliased(expr));
    let columns = read_of(exprs, &inner, nested, names)?;
    if columns.is_empty() {
        return Err(PlanError::Unsupported(
            "an EXISTS that reads no column of the query around it, in one that joins",
        ));
    }
    let mut apart = Written::plain(Vec::new(), source);
    (apart.select, apart.where_) = (columns, conjunction(own));
    (query.from.source, query.alias) = (derived(apart), Some(nested));
    Ok(())
}

/// Whether `expr` holds an EXISTS, or a subquery that reads a column of `tables`, its reader's.
pub(super) fn nests_reader(expr: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    let reads = match expr {
        Expr::Exists { .. } => true,
        Expr::Subquery(query) | Expr::InQuery { query, .. } => {
            let own = tables_of(&query.query.from.source, query.query.alias);
            let outer: Vec<_> = (tables.iter().copied())
                .filter(|table| !named(*table, &own))
                .collect();
            exprs(&query.query)
                .into_iter()
                .any(|expr| names_one(expr, &outer))
        }
        _ => false,
    };
    reads || (children(expr).into_iter()).any(|child| nests_reader(child, tables))
}

/// Whether `expr`, a subquery's in it aside, names a column of one of `tables`.
fn names_one(expr: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    matches!(expr, Expr::Name(Name::Column { table, .. }) if named(*table, tables))
        || (children(expr).into_iter()).any(|child| names_one(child, tables))
}

/// The columns of `tables` that `exprs` read, and the subqueries in them, each read as a column
/// that `names` names, as `#j0`, of a query `nested` instead: the items it selects.
fn read_of<'e, 'a: 'e>(
    exprs: impl Iterator<Item = &'e mut Expr<'a>>,
    tables: &[Ident<'a>],
    nested: Ident<'a>,
    names: &'a Names,
) -> Result<Vec<SelectItem<'a>>, PlanError> {
    let mut read = Read {
        nested,
        names,
        columns: Vec::new(),
    };
    for expr in exprs {
        if !read.expr(expr, tables) {
            return Err(PlanError::Unsupported(
                "a column named without its table in a JOIN of a JOIN",
            ));
        }
    }
    Ok(read.columns)
}

/// [`read_of`] as it goes.
struct Read<'a> {
    nested: Ident<'a>,
    names: &'a Names,
    columns: Vec<SelectItem<'a>>,
}

impl<'a> Read<'a> {
    /// Whether each column `expr` names, a subquery's aside, is named with its table.
    fn expr(&mut self, expr: &mut Expr<'a>, tables: &[Ident<'a>]) -> bool {
        let mut qualified = true;
        visit_mut(expr, &mut |expr| {
            match expr {
                Expr::Name(Name::Bare(_)) => qualified = false,
                Expr::Name(Name::Column { table, .. }) if named(*table, tables) => {
                    let column = self.column(expr);
                    *expr = Expr::Name(Name::Column {
                        table: self.nested,
                        column,
                    });
                }
                Expr::Subquery(query)
                | Expr::InQuery { query, .. }
                | Expr::Exists { query, .. } => {
                    self.query(&mut query.query, tables);
                    return true;
                }
                _ => return true,
            }
            false
        });
        qualified
    }

    /// The columns of `tables` that `query`, nested in their reader, reads: those of a table it
    /// reads itself are its own, as is a column it names without a table.
    fn query(&mut self, query: &mut Written<'a>, tables: &[Ident<'a>]) {
        let own = tables_of(&query.from.source, query.alias);
        let outer: Vec<_> = (tables.iter().copied())
            .filter(|table| !named(*table, &own))
            .collect();
        for expr in exprs_mut(query) {
            self.expr(expr, &outer);
        }
    }

    /// The name of the item that is column `expr`.
    fn column(&mut self, expr: &Expr<'a>) -> Ident<'a> {
        let read = self.columns.iter().find(|item| item.expr == *expr);
        read.and_then(|item| item.alias).unwrap_or_else(|| {
            let name = self.names.fresh(Stem::Join);
            self.columns.push(SelectItem {
                expr: expr.clone(),
                alias: Some(name),
            });
            name
        })
    }
}

/// The names of the tables and queries `side` joins, or its own.
pub(super) fn tables<'a>(side: &Joined<'a>) -> Vec<Ident<'a>> {
    tables_of(&side.source, side.alias)
}

/// The names of the tables and queries `source` joins, or its own, `alias` if it has one.
pub(super) fn tables_of<'a>(source: &Source<'a>, alias: Option<Ident<'a>>) -> Vec<Ident<'a>> {
    match source {
        Source::Join(join) => [tables(&join.left), tables(&join.right)].concat(),
        source => alias.or(source.name()).into_iter().collect(),
    }
}

pub(super) fn named(name: Ident<'_>, names: &[Ident<'_>]) -> bool {
    names.iter().any(|own| same_name(*own, name))
}

/// Whether `conjunct` asks something of `tables`' columns alone, so that it may be asked before
/// they are joined to another: a test of them, or an IN of a query that reads no table around it.
fn asks_only(conjunct: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    match conjunct {
        Expr::InQuery { left, query, .. } => {
            reads_only(left, tables) && !names_outer(&query.query, &[])
        }
        conjunct => reads_only(conjunct, tables),
    }
}

/// Whether `query`, or a query in it, names a column of a table that neither it reads nor a query
/// around it that reads `around`.
pub(super) fn names_outer(query: &Written<'_>, around: &[Ident<'_>]) -> bool {
    let own = [around, &tables_of(&query.from.source, query.alias)].concat();
    let outer = |expr: &Expr<'_>| matches!(expr, Expr::Name(Name::Column { table, .. }) if !named(*table, &own));
    (exprs(query).into_iter()).any(|expr| reads(expr, &outer))
        || (nested(query).into_iter()).any(|nested| names_outer(nested, &own))
}

/// Whether each name in `expr` is of a column of `tables`, and it reads no subquery.
pub(super) fn reads_only(expr: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    match expr {
        Expr::Name(Name::Column { table, .. }) => named(*table, tables),
        Expr::Name(Name::Bare(_))
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InQuery { .. } => false,
        expr => children(expr)
            .into_iter()
            .all(|child| reads_only(child, tables)),
    }
}

#[cfg(test)]
mod tests;
