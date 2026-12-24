//! Columns named without their table, named with it: in a query of several tables, the one that
//! has the column, and in a subquery, the table of a query around it where its own have none of
//! the name. A pure rewrite of the syntax tree as parsed, before [`super::unnest`], whose
//! rewrites tell a join's sides and a subquery's outer columns by those names.

use super::lower::same_name;
use super::plan::output_name;
use super::quantiles::has_quantile;
use super::walk::{exprs, visit_mut};
use super::{Expr, Ident, JoinKind, Names, PlanError, SelectItem, Source, TableShape, Written};
use wcol_predicate::CmpOp;

/// The names of a table's or query's columns: `None` where they are not known.
type Columns<'t> = Option<Vec<Ident<'t>>>;

/// The tables and WITH queries a FROM may name, a later one hiding an earlier of its name.
type Known<'t> = Vec<(Ident<'t>, Columns<'t>)>;

/// A table or query a FROM reads, by the name that qualifies its columns.
struct Side<'a, 't> {
    name: Option<Ident<'a>>,
    columns: Columns<'t>,
}

/// What a query's expressions may name columns of: its own sides, then the queries' around it.
struct Scope<'s, 'a, 't> {
    sides: Vec<Side<'a, 't>>,
    /// Whether it reads a JOIN, whose columns are named with their table: a SEMI JOIN has one side.
    joined: bool,
    outer: Option<&'s Scope<'s, 'a, 't>>,
}

/// `query`, a job's, of `tables`, each column named with its table where that says more than its
/// name does; the names of its result columns, as written, kept in `names`.
pub(super) fn qualify<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
) -> Result<(), PlanError> {
    let known: Known<'_> = (tables.iter())
        .map(|table| {
            let columns = table.columns.iter().map(|&name| Ident(name)).collect();
            (Ident(table.name), Some(columns))
        })
        .collect();
    qualify_in(query, &known, None, names).map(|_| ())
}

/// [`qualify`] of `query`, `outer` the query around it: its columns' names.
fn qualify_in<'a: 't, 't>(
    query: &mut Written<'a>,
    known: &Known<'t>,
    outer: Option<&Scope<'_, 'a, 't>>,
    names: &'a Names,
) -> Result<Columns<'t>, PlanError> {
    let mut known = known.clone();
    for cte in &mut query.from.with {
        let own = qualify_in(&mut cte.query, &known, outer, names)?;
        known.push((cte.name, renamed(own, &cte.columns)));
    }
    let sides = sides(&mut query.from.source, query.alias, &known, outer, names)?;
    let joined = matches!(query.from.source, Source::Join(_));
    let scope = Scope {
        sides,
        joined,
        outer,
    };
    let naming = Naming {
        scope: &scope,
        known: &known,
        names,
    };
    // A name an alias has is the alias's in ORDER BY and HAVING, and in GROUP BY and QUALIFY where
    // no table has it.
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    if joined {
        for item in &mut query.select {
            let column = matches!(
                item.expr,
                Expr::Star | Expr::Ident(_) | Expr::Qualified { .. }
            );
            if item.alias.is_none() && !column {
                item.alias = Some(names.add(output_name(&item.expr)));
            }
        }
    }
    for item in &mut query.select {
        naming.name(&mut item.expr, &[], false)?;
    }
    if let Some(expr) = &mut query.where_ {
        naming.name(expr, &[], false)?;
    }
    let sets = !query.sets.is_empty();
    let spelled_out = joined || sets || exprs(query).into_iter().any(has_quantile);
    for expr in &mut query.group_by {
        naming.name(expr, &aliases, false)?;
        // A key of a JOIN, of one of several sets or beside a quantile, that no table has a column
        // of is the item of its name, which their rewrites could not tell from a column.
        let known = scope.sides.iter().all(|side| side.columns.is_some());
        if let (Expr::Int(at), true) = (&*expr, sets) {
            let item = usize::try_from(*at).ok().and_then(|at| at.checked_sub(1));
            let item = item.and_then(|at| query.select.get(at));
            let past = PlanError::Invalid("GROUP BY a position that SELECT does not have");
            *expr = item.ok_or(past)?.expr.clone();
        } else if let (Expr::Ident(name), true, true) = (&*expr, known, spelled_out) {
            if side_of(&scope, *name)?.is_some() {
                continue;
            }
            let of_name = |(_, item): &(i64, &SelectItem<'a>)| {
                item.alias.is_some_and(|alias| same_name(alias, *name))
            };
            if let Some((at, item)) = (1..).zip(&query.select).find(of_name) {
                *expr = match item.expr {
                    // Of one set, a whole number would be a position.
                    Expr::Int(_) if !sets => Expr::Int(at),
                    _ => item.expr.clone(),
                };
            }
        }
    }
    if let Some(expr) = &mut query.qualify {
        naming.name(expr, &aliases, false)?;
    }
    let ordered = query.order_by.iter_mut().map(|item| &mut item.expr);
    for expr in query.having.iter_mut().chain(ordered) {
        naming.name(expr, &aliases, true)?;
    }
    Ok(output(&query.select, &scope.sides))
}

/// The names of the columns `select` gives of `sides`: an expression without an alias has none.
fn output<'a: 't, 't>(select: &[SelectItem<'a>], sides: &[Side<'a, 't>]) -> Columns<'t> {
    let mut columns = Vec::new();
    for item in select {
        match item.expr {
            Expr::Star => {
                for side in sides {
                    columns.extend(side.columns.as_ref()?);
                }
            }
            _ => columns.extend(item.name()),
        }
    }
    Some(columns)
}

/// `own`, the columns of a query, as `columns` names them, if it does.
fn renamed<'a: 't, 't>(own: Columns<'t>, columns: &[Ident<'a>]) -> Columns<'t> {
    match columns {
        [] => own,
        columns => Some(columns.to_vec()),
    }
}

/// The sides `source`, named `alias`, gives its reader, each query in it qualified, and each ON,
/// which reads the sides of its own JOIN alone.
fn sides<'a: 't, 't>(
    source: &mut Source<'a>,
    alias: Option<Ident<'a>>,
    known: &Known<'t>,
    outer: Option<&Scope<'_, 'a, 't>>,
    names: &'a Names,
) -> Result<Vec<Side<'a, 't>>, PlanError> {
    let side = match source {
        Source::OneRow => return Ok(Vec::new()),
        Source::Named(name) => Side {
            name: Some(alias.unwrap_or(*name)),
            columns: (known.iter().rfind(|(own, _)| same_name(*own, *name)))
                .and_then(|(_, columns)| columns.clone()),
        },
        Source::Nested { query, columns, .. } => Side {
            name: alias,
            columns: renamed(qualify_in(query, known, outer, names)?, columns),
        },
        Source::SetOp(set_op) => {
            let mut first = None;
            for operand in &mut set_op.operands {
                let columns = qualify_in(&mut operand.query, known, outer, names)?;
                first.get_or_insert(columns);
            }
            Side {
                name: alias,
                columns: first.flatten(),
            }
        }
        Source::Join(join) => {
            let (left, right) = (&mut join.left, &mut join.right);
            let mut both = sides(&mut left.source, left.alias, known, outer, names)?;
            let kept = both.len();
            both.extend(sides(&mut right.source, right.alias, known, outer, names)?);
            let mut scope = Scope {
                sides: both,
                joined: true,
                outer,
            };
            for column in std::mem::take(&mut join.using) {
                let equal = joined_by(&mut scope.sides, kept, column, join.kind)?;
                join.on = Some(match join.on.take() {
                    Some(on) => Expr::And(Box::new(on), Box::new(equal)),
                    None => equal,
                });
            }
            if let Some(on) = &mut join.on {
                let naming = Naming {
                    scope: &scope,
                    known,
                    names,
                };
                naming.name(on, &[], false)?;
            }
            if matches!(join.kind, JoinKind::Semi | JoinKind::Anti) {
                scope.sides.truncate(kept);
            }
            return Ok(scope.sides);
        }
    };
    Ok(vec![side])
}

/// The equality that `USING (column)` is of a JOIN of `sides`, the first `left` of them its left
/// ones. Its column is then the left side's alone where it is named without a table: a FULL JOIN's
/// is either's, so there it must be named with one.
fn joined_by<'a: 't, 't>(
    sides: &mut [Side<'a, 't>],
    left: usize,
    column: Ident<'a>,
    kind: JoinKind,
) -> Result<Expr<'a>, PlanError> {
    let (left, right) = sides.split_at_mut(left);
    let of = |sides: &[Side<'a, 't>]| {
        let has = |side: &&Side<'a, 't>| match &side.columns {
            Some(columns) => columns.iter().any(|name| same_name(*name, column)),
            None => true,
        };
        let mut having = sides.iter().filter(has);
        match (having.next(), having.next()) {
            (
                Some(Side {
                    name: Some(table), ..
                }),
                None,
            ) => Ok(Box::new(Expr::Qualified {
                table: *table,
                column,
            })),
            _ => Err(PlanError::Invalid(
                "USING a column that not just one table on each side of its JOIN has",
            )),
        }
    };
    let equal = Expr::Compare {
        op: CmpOp::Eq,
        left: of(left)?,
        right: of(right)?,
    };
    if kind != JoinKind::Full {
        for columns in right.iter_mut().filter_map(|side| side.columns.as_mut()) {
            columns.retain(|name| !same_name(*name, column));
        }
    }
    Ok(equal)
}

/// What names the columns of a query's expressions.
struct Naming<'s, 'a, 't> {
    scope: &'s Scope<'s, 'a, 't>,
    known: &'s Known<'t>,
    names: &'a Names,
}

impl<'a: 't, 't> Naming<'_, 'a, 't> {
    /// Names the columns in `expr`, and in the queries it nests, with their tables. A name of
    /// `aliases` is a column only where `scope`'s own sides have one, and not where `first`, but
    /// in an aggregate, which reads no alias.
    fn name(
        &self,
        expr: &mut Expr<'a>,
        aliases: &[Ident<'a>],
        first: bool,
    ) -> Result<(), PlanError> {
        let mut named = Ok(());
        visit_mut(expr, &mut |expr| {
            if named.is_err() {
                return false;
            }
            match expr {
                Expr::Ident(column) => {
                    let alias = aliases.iter().any(|alias| same_name(*alias, *column));
                    if alias && first {
                        return false;
                    }
                    match table_of(self.scope, *column, alias) {
                        Ok(Some(table)) => {
                            let column = *column;
                            *expr = Expr::Qualified { table, column };
                        }
                        Ok(None) => {}
                        Err(err) => named = Err(err),
                    }
                    false
                }
                Expr::Agg { arg, .. } if !aliases.is_empty() => {
                    named = self.name(arg, &[], false);
                    false
                }
                Expr::Subquery(query)
                | Expr::InQuery { query, .. }
                | Expr::Exists { query, .. } => {
                    let outer = Some(self.scope);
                    named = qualify_in(&mut query.query, self.known, outer, self.names).map(|_| ());
                    true
                }
                _ => true,
            }
        });
        named
    }
}

/// The table to name `column` with: `None` where its name says as much, as that of a query's one
/// table does, or no table is known to have it. `own` looks in the query's own tables alone.
fn table_of<'a>(
    scope: &Scope<'_, 'a, '_>,
    column: Ident<'_>,
    own: bool,
) -> Result<Option<Ident<'a>>, PlanError> {
    let known = |scope: &Scope<'_, '_, '_>| scope.sides.iter().all(|side| side.columns.is_some());
    if !known(scope) {
        return Ok(None);
    }
    if let Some(side) = side_of(scope, column)? {
        return Ok(side.name.filter(|_| scope.joined));
    }
    let mut hidden: Vec<Ident<'a>> = Vec::new();
    let mut inner = scope;
    while let Some(outer) = inner.outer.filter(|outer| !own && known(outer)) {
        hidden.extend(inner.sides.iter().filter_map(|side| side.name));
        if let Some(side) = side_of(outer, column)? {
            // A table of the name nearer than it would be read in its place.
            let reached = |name: &Ident<'a>| !hidden.iter().any(|own| same_name(*own, *name));
            return Ok(side.name.filter(reached));
        }
        inner = outer;
    }
    Ok(None)
}

/// The side of `scope` that has `column`: refused where two do.
fn side_of<'s, 'a, 't>(
    scope: &'s Scope<'_, 'a, 't>,
    column: Ident<'_>,
) -> Result<Option<&'s Side<'a, 't>>, PlanError> {
    let has = |side: &&Side<'a, 't>| {
        let columns = side.columns.iter().flatten();
        columns.into_iter().any(|name| same_name(*name, column))
    };
    let mut sides = scope.sides.iter().filter(has);
    let found = sides.next();
    match sides.next() {
        None => Ok(found),
        Some(_) => Err(PlanError::Invalid(
            "a column named without its table, which two tables the query reads have",
        )),
    }
}

#[cfg(test)]
mod tests;
