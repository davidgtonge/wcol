//! The names in a query that nothing in it gives, which the queries around it must: a correlated
//! subquery's. A rewrite may leave fewer of them, as where it joins such a subquery, and never
//! more: a name it moves to where nothing gives it is refused, or read from another table. In tests
//! and in builds for debugging, [`FreeNames::check`] sees to that after each rewrite.

use super::lower::same_name;
use super::plan::output_name;
use super::unnest::Ctes;
use super::walk::{children, nested};
use super::{own_name, Expr, Ident, JoinKind, Name, SelectItem, Source, TableShape, Written};
use std::borrow::Cow;

/// The names of a table's or query's columns: `None` where they are not known.
type Columns<'q> = Option<Vec<Cow<'q, str>>>;

/// The tables and WITH queries a FROM may name, a later one hiding an earlier of its name.
type Known<'q> = Vec<(Ident<'q>, Columns<'q>)>;

/// The names free in a query, as it is rewritten.
pub(super) struct FreeNames<'q, 'a> {
    known: Known<'q>,
    names: Vec<Name<'a>>,
    /// The SELECT aliases in it. A rewrite may leave one where it names nothing, which planning
    /// refuses, until [`super::settle`] writes each out.
    aliases: Vec<Ident<'a>>,
}

impl<'q, 'a: 'q> FreeNames<'q, 'a> {
    /// Those of `query`, which may read `tables` and `ctes`, whose own it then has.
    pub(super) fn of(query: &Written<'a>, tables: &[TableShape<'q>], ctes: &'q Ctes<'a>) -> Self {
        let (mut known, mut names, mut aliases) = (Known::new(), Vec::new(), Vec::new());
        if cfg!(debug_assertions) {
            known.extend(tables.iter().map(|table| {
                let columns = table.columns.iter().copied().map(Cow::Borrowed);
                (Ident(table.name), Some(columns.collect()))
            }));
            for (name, query) in ctes {
                let read = query.as_ref().map(|query| read(query, &known));
                let (columns, free) = read.map_or_else(Default::default, |r| (r.columns, r.free));
                known.push((*name, columns));
                names.extend(free);
            }
            names.extend(read(query, &known).free);
            aliases.extend(aliases_in(query));
        }
        Self {
            known,
            names,
            aliases,
        }
    }

    /// Stops a build for debugging where `rewrite` has left `query` with a name as written, or with
    /// a free name that it didn't have. Names are compared by their columns alone, as a rewrite may
    /// turn `t.c` into `c`. Those that were free stay allowed: `qualify` leaves a column that no
    /// table has to planning, which refuses it.
    pub(super) fn check(&self, query: &Written<'a>, rewrite: &str) {
        if cfg!(debug_assertions) {
            let names = read(query, &self.known).free;
            let is_new = |name: &&Name<'a>| {
                let is = |had: Ident<'a>| same_name(had, name.column());
                match name {
                    Name::AsWritten(_) => true,
                    Name::Bare(_) if self.aliases.iter().any(|alias| is(*alias)) => false,
                    Name::Bare(_) | Name::Column { .. } => {
                        !self.names.iter().any(|name| is(name.column()))
                    }
                }
            };
            let new = names.iter().find(is_new);
            assert!(
                new.is_none(),
                "{rewrite}: {new:?} is given by nothing in {query:?}"
            );
        }
    }
}

/// The aliases in `query` and in the queries it nests.
fn aliases_in<'a>(query: &Written<'a>) -> Vec<Ident<'a>> {
    (query.select.iter().filter_map(|item| item.alias))
        .chain(nested(query).into_iter().flat_map(aliases_in))
        .collect()
}

/// What a query is to its reader: the columns it gives, and the names it leaves to be given.
struct Read<'q, 'a> {
    columns: Columns<'q>,
    free: Vec<Name<'a>>,
}

/// An item of a FROM, by the name that qualifies its columns.
struct Item<'q> {
    name: Option<Ident<'q>>,
    columns: Columns<'q>,
}

impl Item<'_> {
    fn gives(&self, name: Name<'_>) -> bool {
        let (table, column) = name.parts();
        let is = |table| {
            (self.name).is_some_and(|own| same_name(own, table) || same_name(own_name(own), table))
        };
        let has =
            |columns: &Vec<Cow<'_, str>>| (columns.iter()).any(|own| same_name(Ident(own), column));
        table.is_none_or(is) && self.columns.as_ref().is_none_or(has)
    }
}

/// What the expressions of a query may name.
struct Scope<'s, 'q> {
    known: &'s Known<'q>,
    items: Vec<Item<'q>>,
}

fn read<'q, 'a>(query: &'q Written<'a>, known: &Known<'q>) -> Read<'q, 'a> {
    let (mut known, mut free) = (known.clone(), Vec::new());
    for cte in &query.from.with {
        let columns = columns_of(&cte.query, &cte.columns, &known, &mut free);
        known.push((cte.name, columns));
    }
    let items = items(&query.from.source, query.alias, &known, &mut free);
    let scope = Scope {
        known: &known,
        items,
    };
    let rows = (query.select.iter().map(|item| &item.expr)).chain(&query.where_);
    for expr in rows {
        scope.leave(expr, &[], &mut free);
    }
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    let results = (query.group_by.iter())
        .chain(&query.having)
        .chain(&query.qualify)
        .chain(query.order_by.iter().map(|item| &item.expr));
    for expr in results {
        scope.leave(expr, &aliases, &mut free);
    }
    Read {
        columns: scope.output(&query.select),
        free,
    }
}

/// The columns of `query`, the first of them named `given`, for a reader that gives none of its
/// names: those it leaves are added to `free`.
fn columns_of<'q, 'a>(
    query: &'q Written<'a>,
    given: &[Ident<'a>],
    known: &Known<'q>,
    free: &mut Vec<Name<'a>>,
) -> Columns<'q>
where
    'a: 'q,
{
    let mut read = read(query, known);
    free.append(&mut read.free);
    for (own, given) in read.columns.iter_mut().flatten().zip(given) {
        *own = Cow::Borrowed(given.0);
    }
    read.columns
}

/// What `source`, named `alias`, gives its reader, the names its queries and its ONs leave added to
/// `free`: an ON reads the sides of its own JOIN alone.
fn items<'q, 'a>(
    source: &'q Source<'a>,
    alias: Option<Ident<'a>>,
    known: &Known<'q>,
    free: &mut Vec<Name<'a>>,
) -> Vec<Item<'q>> {
    let (name, columns) = match source {
        Source::OneRow => return Vec::new(),
        Source::Named(name) => {
            let found = known.iter().rfind(|(own, _)| same_name(*own, *name));
            (
                alias.or(Some(*name)),
                found.and_then(|(_, columns)| columns.clone()),
            )
        }
        Source::Nested { query, columns, .. } => (alias, columns_of(query, columns, known, free)),
        Source::SetOp(set_op) => {
            let mut operands = (set_op.operands.iter())
                .map(|operand| columns_of(&operand.query, &[], known, free))
                .collect::<Vec<_>>()
                .into_iter();
            (alias, operands.next().flatten())
        }
        Source::Made(made) => {
            let names = made.names().into_iter().map(Cow::Owned).collect();
            (alias, Some(names))
        }
        Source::Join(join) => {
            let (left, right) = (&join.left, &join.right);
            let mut both = items(&left.source, left.alias, known, free);
            let kept = both.len();
            both.extend(items(&right.source, right.alias, known, free));
            let mut scope = Scope { known, items: both };
            if let Some(on) = &join.on {
                scope.leave(on, &[], free);
            }
            if matches!(join.kind, JoinKind::Semi | JoinKind::Anti) {
                scope.items.truncate(kept);
            }
            return scope.items;
        }
    };
    vec![Item { name, columns }]
}

impl<'q> Scope<'_, 'q> {
    fn gives(&self, name: Name<'_>) -> bool {
        !matches!(name, Name::AsWritten(_)) && self.items.iter().any(|item| item.gives(name))
    }

    /// Adds to `free` the names in `expr`, and those its queries leave, that none of the items
    /// gives: nor, but in an aggregate, which reads rows, one of `aliases`.
    fn leave<'a>(&self, expr: &'q Expr<'a>, aliases: &[Ident<'a>], free: &mut Vec<Name<'a>>) {
        let mut rest = vec![(expr, aliases)];
        while let Some((expr, aliases)) = rest.pop() {
            match expr {
                Expr::Name(name) => {
                    let is_alias = matches!(name, Name::Bare(name)
                        if aliases.iter().any(|alias| same_name(*alias, *name)));
                    free.extend(Some(*name).filter(|name| !is_alias && !self.gives(*name)));
                }
                Expr::Subquery(query)
                | Expr::InQuery { query, .. }
                | Expr::Exists { query, .. } => {
                    let left = read(&query.query, self.known).free;
                    free.extend(left.into_iter().filter(|name| !self.gives(*name)));
                }
                _ => {}
            }
            let aliases = match expr {
                Expr::Agg { .. } => &[],
                _ => aliases,
            };
            rest.extend(children(expr).into_iter().map(|child| (child, aliases)));
        }
    }

    /// The names of the columns that `select` gives.
    fn output(&self, select: &'q [SelectItem<'_>]) -> Columns<'q> {
        let mut columns = Vec::new();
        for item in select {
            match (&item.expr, item.name()) {
                (Expr::Star, _) => {
                    for item in &self.items {
                        columns.extend(item.columns.clone()?);
                    }
                }
                (Expr::StarBut(_) | Expr::StarOf { .. }, _) => return None,
                (_, Some(name)) => columns.push(Cow::Borrowed(name.0)),
                (expr, None) => columns.push(Cow::Owned(output_name(expr))),
            }
        }
        Some(columns)
    }
}

#[cfg(test)]
mod tests;
