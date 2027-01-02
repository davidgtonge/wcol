//! A query as written made a query of one table: each query of its WITH or nested in its FROM
//! is merged into its reader where that is exactly what the reader asked, else read as the
//! table a step of the job wrote of its rows. A pure rewrite of the syntax tree, before any
//! planning.

use std::borrow::Cow;

use super::looked_up::{found, found_by, looked_up, LookupTable};
use super::lower::{lower, lower_one, same_name, Nested, Read};
use super::plan::{has_aggregate, MICROS_PER_DAY};
use super::walk::{children, exprs, nested};
use super::{
    CastKind, Cte, Expr, Ident, JoinKind, Name, Number, NumberKind, PlanError, Query, Reads,
    SelectItem, SetOp, Source, Subquery, Written,
};
use wcol_data::date::civil_from_days;
use wcol_predicate::Bits;

/// What a nested query gave, by its id, once the steps before it ran.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    /// A subquery's values: of its one column, in each of its rows.
    Values(Vec<Value>),
    /// The integers of a set a join implies, each once.
    Ints(Bits),
    /// The name of the table a step wrote a CTE's or derived table's rows to ([`merges`]), or a
    /// UNION ALL's operand its own.
    Table(String),
    /// A CTE or derived table its readers merge into themselves.
    Merged,
    /// The rows that its reader looks up.
    Lookup(LookupTable),
}

/// A value a subquery answered, which stands in its place as a literal.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Int(i64),
    Truth(bool),
    /// A DECIMAL, `units` of 10^-`scale`.
    Decimal {
        units: i128,
        scale: u8,
    },
    /// An integer SUM past 64 bits.
    Sum(i128),
    /// A finite double, and what DuckDB computes it as.
    Float(f64, NumberKind),
    Text(String),
    /// A day, as `YYYY-MM-DD`.
    Date(String),
    /// A TIMESTAMP, or a TIMESTAMPTZ if `utc`: microseconds from 1970-01-01, UTC.
    Timestamp {
        micros: i64,
        utc: bool,
    },
    /// NULL, and its column's type.
    Null(CastKind),
}

impl Value {
    /// The finite `value`, a `number` in DuckDB, or a DOUBLE where that is no fraction.
    pub fn float(value: f64, number: NumberKind) -> Option<Self> {
        let kind = match number {
            NumberKind::Integer => NumberKind::Double,
            kind => kind,
        };
        value.is_finite().then_some(Self::Float(value, kind))
    }

    /// The literal that stands for it.
    pub(super) fn expr(&self) -> Expr<'_> {
        match self {
            Self::Int(value) => Expr::Int(*value),
            &Self::Truth(truth) => Expr::truth(truth),
            &Self::Decimal { units, scale } => Expr::Number(Number::Scaled { units, scale }),
            &Self::Sum(units) => Expr::Number(Number::Scaled { units, scale: 0 }),
            &Self::Float(value, kind) => Expr::Number(Number::Double(value, kind)),
            Self::Text(text) => Expr::Str(Cow::Borrowed(text)),
            Self::Date(day) => Expr::cast(Expr::Str(Cow::Borrowed(day)), "date"),
            &Self::Timestamp { micros, utc } => timestamp(micros, utc),
            &Self::Null(kind) => Expr::null_of(kind),
        }
    }
}

/// The DATE literal of the day `micros` is in.
pub(super) fn date<'a>(micros: i64) -> Expr<'a> {
    let day = day_text(micros.div_euclid(MICROS_PER_DAY));
    Expr::cast(Expr::Str(Cow::Owned(day)), "date")
}

/// The TIMESTAMP literal, or the TIMESTAMPTZ one if `utc`, of `micros` ([`time_text`]).
pub(super) fn timestamp<'a>(micros: i64, utc: bool) -> Expr<'a> {
    let ty = if utc { "timestamptz" } else { "timestamp" };
    Expr::cast(Expr::Str(Cow::Owned(time_text(micros))), ty)
}

/// `micros` from 1970-01-01, of the years 1 to 9999, as `YYYY-MM-DD HH:MM:SS.ffffff`.
fn time_text(micros: i64) -> String {
    let day = day_text(micros.div_euclid(MICROS_PER_DAY));
    let of_day = micros.rem_euclid(MICROS_PER_DAY);
    let (seconds, fraction) = (of_day / 1_000_000, of_day % 1_000_000);
    let (hours, minutes, seconds) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    format!("{day} {hours:02}:{minutes:02}:{seconds:02}.{fraction:06}")
}

/// `days` from 1970-01-01, of the years 1 to 9999, as `YYYY-MM-DD`.
fn day_text(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// `query` as a query of one table, each query it reads merged into it ([`lower`]), and its
/// SELECT list as written, which names its result columns. A query nested in it whose answer
/// is in `answers`, by its id ([`super::Subquery::id`]), is its literals or its table.
pub fn inline<'a>(
    query: &Written<'a>,
    answers: &'a [Answer],
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    inline_in(query, &[], answers)
}

/// A nested query made a query of one table, as [`inline`] makes one.
#[derive(Clone)]
pub struct Inlined<'a> {
    pub query: Query<'a>,
    /// Its SELECT list as written, renamed by a CTE's or derived table's column names: it names
    /// its result columns.
    pub written: Vec<SelectItem<'a>>,
    pub nesting: Nesting,
}

/// Where a nested query stands, and what it gives its reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nesting {
    /// A subquery `IN` reads, as a set of values.
    Listed,
    /// A subquery read as one value.
    Value,
    /// A CTE or derived table that a step writes as a table ([`merges`]).
    Table,
    /// A CTE or derived table its readers merge into themselves.
    Merged,
    /// An operand of a UNION ALL, `count` of them numbered from `first`, each a step that writes
    /// its rows to the one table their reader reads.
    Operand { first: usize, count: usize },
    /// A table that its reader looks rows up in, by the column at place `key` of its SELECT list.
    Lookup { key: usize },
}

/// Nested query `id` of `query` made a query of one table where it stands, the WITHs around it
/// in scope; `None` when `query` has none of that id. The queries it reads come before it, and
/// `answers` has them. Of the queries around it, it reads none: a name of one is refused.
pub fn subquery<'a>(
    query: &Written<'a>,
    id: usize,
    answers: &'a [Answer],
) -> Result<Option<Inlined<'a>>, PlanError> {
    let outermost = query;
    let Some((found, stands, scope)) = find(query, id, &[]) else {
        return Ok(None);
    };
    let (mut query, written) = inline_in(found, &scope, answers).map_err(|err| match err {
        PlanError::UnknownTable(_) => PlanError::Unsupported(
            "a subquery that names a table it does not read, as a correlated subquery does",
        ),
        err => err,
    })?;
    // A JOIN reads a table on each side. One that pads this side reads what it computes from a
    // step's table ([`computes`]), and a FULL one the rows it keeps: a filter in the WHERE would
    // drop the other side's rows of no match, and one in the ON keep the rows it fails.
    let apart = |name| {
        let joins = joined(outermost, id, name);
        let padded = joins.iter().any(|(_, padded)| *padded);
        let full = joins.iter().any(|(kind, _)| *kind == JoinKind::Full);
        padded && computes(&query)
            || full && query.where_.is_some()
            || !joins.is_empty() && query.from.table().is_none()
    };
    let key = found_by(outermost, id).and_then(|key| {
        let is_key = |item: &SelectItem<'_>| item.alias.is_some_and(|own| same_name(own, key));
        written.iter().position(is_key)
    });
    let (nesting, written) = match stands {
        Found::Table { .. } if key.is_some() => (
            Nesting::Lookup {
                key: key.unwrap_or(0),
            },
            written,
        ),
        Found::Value { listed: true } => (Nesting::Listed, written),
        Found::Value { listed: false } => (Nesting::Value, written),
        Found::Operand(operands) => {
            let (first, count) = (operands[0].id, operands.len());
            (Nesting::Operand { first, count }, written)
        }
        Found::Table { name, .. } if merges_table(&query) && !apart(name) => {
            (Nesting::Merged, written)
        }
        Found::Table { columns, .. } => (Nesting::Table, renamed(&query, written, columns)?),
    };
    // IN reads a set: a query of one column's rows, none grouped or cut, gives each value once,
    // grouped by it as `lower` groups a DISTINCT.
    let one_column = matches!(query.select.as_slice(), [item] if !item.expr.is_star());
    if nesting == Nesting::Listed && one_column && merges_table(&query) {
        query.group_by = vec![query.select[0].expr.clone()];
        query.order_by.clear();
    }
    Ok(Some(Inlined {
        query,
        written,
        nesting,
    }))
}

/// The rows of `table`, a set a step wrote, as a subquery `IN` reads.
pub fn listed(table: &str) -> Result<Inlined<'_>, PlanError> {
    let rows = Written::plain(vec![Expr::Star], Source::Named(Ident(table)));
    let (query, written) = inline(&rows, &[])?;
    Ok(Inlined {
        query,
        written,
        nesting: Nesting::Listed,
    })
}

/// What a nested query is where it stands: a subquery in an expression, a CTE or derived table
/// with names for its columns, or one of a UNION ALL's operands.
#[derive(Clone, Copy)]
enum Found<'s, 'a> {
    Value {
        listed: bool,
    },
    Table {
        columns: &'s [Ident<'a>],
        /// A CTE's name.
        name: Option<Ident<'a>>,
    },
    Operand(&'s [Subquery<'a>]),
}

/// Nested query `id` in `query`, what it is, and the WITH queries in scope where it stands,
/// `outer` around `query`.
fn find<'s, 'a>(
    query: &'s Written<'a>,
    id: usize,
    outer: &[&'s Cte<'a>],
) -> Option<(&'s Written<'a>, Found<'s, 'a>, Vec<&'s Cte<'a>>)> {
    let with = &query.from.with;
    let scope = |count| {
        outer
            .iter()
            .copied()
            .chain(&with[..count])
            .collect::<Vec<_>>()
    };
    for (at, cte) in with.iter().enumerate() {
        if cte.id == id {
            let table = Found::Table {
                columns: &cte.columns,
                name: Some(cte.name),
            };
            return Some((&cte.query, table, scope(at)));
        }
        if let Some(found) = find(&cte.query, id, &scope(at)) {
            return Some(found);
        }
    }
    let scope = scope(with.len());
    let sources = match &query.from.source {
        Source::Join(join) => vec![&join.left.source, &join.right.source],
        source => vec![source],
    };
    for source in sources {
        let Source::Nested {
            id: nested,
            query,
            columns,
        } = source
        else {
            continue;
        };
        if *nested == id {
            let name = None;
            return Some((query, Found::Table { columns, name }, scope));
        }
        if let Some(found) = find(query, id, &scope) {
            return Some(found);
        }
    }
    if let Source::SetOp(SetOp { operands, .. }) = &query.from.source {
        for operand in operands {
            if operand.id == id {
                return Some((&operand.query, Found::Operand(operands), scope));
            }
            if let Some(found) = find(&operand.query, id, &scope) {
                return Some(found);
            }
        }
    }
    let mut exprs = exprs(query);
    while let Some(expr) = exprs.pop() {
        let (subquery, listed) = match expr {
            Expr::Subquery(subquery) => (subquery, false),
            Expr::InQuery { query, .. } => (query, true),
            _ => {
                exprs.extend(children(expr));
                continue;
            }
        };
        if subquery.id == id {
            return Some((&subquery.query, Found::Value { listed }, scope));
        }
        if let Some(found) = find(&subquery.query, id, &scope) {
            return Some(found);
        }
        exprs.extend(children(expr));
    }
    None
}

/// How the JOINs in `query`, and in the queries in it, read nested query `id`, or a WITH's query
/// by the `name` of that one: each one's kind, and whether it pads that side ([`JoinKind::pads`]).
fn joined(query: &Written<'_>, id: usize, name: Option<Ident<'_>>) -> Vec<(JoinKind, bool)> {
    let of_it = |source: &Source<'_>| match source {
        Source::Nested { id: own, .. } => *own == id,
        Source::Named(own) => name.is_some_and(|name| same_name(*own, name)),
        _ => false,
    };
    let own = match &query.from.source {
        Source::Join(join) => (join.kind.pads().into_iter())
            .zip([&join.left, &join.right])
            .filter(|(_, side)| of_it(&side.source))
            .map(|(padded, _)| (join.kind, padded))
            .collect(),
        _ => Vec::new(),
    };
    let nested = nested(query).into_iter();
    own.into_iter()
        .chain(nested.flat_map(|nested| joined(nested, id, name)))
        .collect()
}

/// [`inline`] of `query`, where the queries of WITHs around it, `outer`, are in scope: a later
/// one hides an earlier of its name. Nesting is bounded by the parser's count of nested queries.
fn inline_in<'s, 'a>(
    query: &'s Written<'a>,
    outer: &[&'s Cte<'a>],
    answers: &'a [Answer],
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    let with = &query.from.with;
    for (at, cte) in with.iter().enumerate() {
        if with[..at]
            .iter()
            .any(|before| same_name(before.name, cte.name))
        {
            return Err(PlanError::Invalid("a WITH names two queries alike"));
        }
    }
    if let Source::Made(made) = &query.from.source {
        // Their step names their columns.
        let columns = vec![Expr::Null; made.names().len()];
        let query = Query::of(columns, Reads::Made(made.clone()));
        let written = query.select.clone();
        return Ok((query, written));
    }
    let scope: Vec<&Cte<'a>> = outer.iter().copied().chain(with).collect();
    let Source::Join(join) = &query.from.source else {
        let side = side(&query.from.source, query.alias, &scope, answers)?;
        return lower(query, &side.read(), answers);
    };
    if let (Some(table), Some(found)) = (looked_up(join, answers), found(join)) {
        let left = side(&join.left.source, join.left.alias, &scope, answers)?;
        let left = left.read();
        let read = Read::Found {
            left: &left,
            key: &lower_one(&found.key, &left, answers)?,
            name: join.right.alias,
            table,
            rest: &found.rest,
        };
        return lower(query, &read, answers);
    }
    let [left, right] = [&join.left, &join.right].map(|joined| {
        let side = side(&joined.source, joined.alias, &scope, answers)?;
        let name = side.name().ok_or(PlanError::Unsupported(
            "a JOIN of a derived table without a name",
        ))?;
        Ok::<_, PlanError>((name, side))
    });
    let (left, right) = (left?, right?);
    let sides = [(left.0, left.1.read()), (right.0, right.1.read())];
    let read = Read::Join {
        sides: &sides,
        kind: join.kind,
        on: join.on.as_ref(),
    };
    lower(query, &read, answers)
}

/// What a query reads of `source`, named `alias`, the WITHs `scope` around it: a table, the
/// table a step wrote of a nested query, or a nested query merged into its reader.
fn side<'s, 'a>(
    source: &'s Source<'a>,
    alias: Option<Ident<'a>>,
    scope: &[&'s Cte<'a>],
    answers: &'a [Answer],
) -> Result<Side<'a>, PlanError> {
    let (id, name, inner, scope, columns) = match source {
        Source::Named(name) => {
            let Some(at) = scope.iter().rposition(|cte| same_name(cte.name, *name)) else {
                let table = *name;
                let name = alias.unwrap_or(table);
                return Ok(Side::Table { table, name });
            };
            let cte = scope[at];
            let name = Some(alias.unwrap_or(*name));
            (cte.id, name, &cte.query, &scope[..at], &cte.columns)
        }
        Source::Nested {
            id,
            query: inner,
            columns,
        } => (*id, alias, &**inner, scope, columns),
        Source::Join(_) => return Err(PlanError::Unsupported("a JOIN of a JOIN")),
        // The table its operands' steps wrote, under the first's number.
        Source::SetOp(SetOp { operands, .. }) => match answers.get(operands[0].id) {
            Some(Answer::Table(table)) => {
                let table = Ident(table);
                return Ok(Side::Table { table, name: table });
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "a UNION, INTERSECT or EXCEPT outside a query job",
                ))
            }
        },
        // Always nested in its reader, whose [`inline_in`] is its step's.
        Source::Made(_) => {
            return Err(PlanError::Unsupported(
                "rows of no table outside a query job",
            ))
        }
        Source::OneRow => return Err(PlanError::Bug("a SELECT without FROM has no row to read")),
    };
    if let Some(Answer::Table(table)) = answers.get(id) {
        let table = Ident(table);
        let name = name.unwrap_or(table);
        return Ok(Side::Table { table, name });
    }
    let (inner, written) = inline_in(inner, scope, answers)?;
    let nested = merged(inner, written, columns)?;
    Ok(Side::Nested {
        name,
        nested: Box::new(nested),
    })
}

/// What [`side`] found, which a [`Read`] borrows.
enum Side<'a> {
    Table {
        table: Ident<'a>,
        name: Ident<'a>,
    },
    Nested {
        name: Option<Ident<'a>>,
        nested: Box<Nested<'a>>,
    },
}

impl<'a> Side<'a> {
    fn read(&self) -> Read<'_, 'a> {
        match self {
            Self::Table { table, name } => Read::Table {
                table: *table,
                name: *name,
            },
            Self::Nested { name, nested } => Read::Nested {
                name: *name,
                nested,
            },
        }
    }

    fn name(&self) -> Option<Ident<'a>> {
        match self {
            Self::Table { name, .. } => Some(*name),
            Self::Nested { name, .. } => *name,
        }
    }
}

/// Whether `query`, lowered, is merged into its reader, a join too: not where it groups its rows,
/// keeps some of them or computes windows over them, which would not be what the reader asked:
/// its filter would run first. A step writes such a query's rows as a table first
/// ([`Nesting::Table`]).
pub(super) fn merges<From>(query: &Query<'_, From>) -> bool {
    let windowed = query.select.iter().any(|item| has_window(&item.expr));
    let cut = query.limit.is_some() || query.offset.is_some();
    !grouped(query) && !windowed && !cut
}

/// Whether `query` [`merges`] and reads tables that its reader can read in its place: rows of no
/// table have none until their step writes one.
fn merges_table(query: &Query<'_>) -> bool {
    merges(query) && !matches!(query.from, Reads::Made(_))
}

/// Whether `query` selects anything but plain columns. A JOIN that pads it gives such a value as
/// NULL in a row of no match, where the same expression of that row's NULLs may not be: a
/// constant, a COALESCE. So its reader reads it from a step's table.
fn computes(query: &Query<'_>) -> bool {
    let plain = |item: &SelectItem<'_>| {
        item.expr.is_star() || matches!(item.expr, Expr::Name(Name::Bare(_)))
    };
    !query.select.iter().all(plain)
}

/// Whether `query` groups its rows: by its keys, or into one group of its aggregates.
pub(super) fn grouped<From>(query: &Query<'_, From>) -> bool {
    let aggregates = query.select.iter().any(|item| has_aggregate(&item.expr));
    !query.group_by.is_empty() || query.having.is_some() || aggregates
}

/// Whether `expr` holds a window function.
pub(super) fn has_window(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Window(_)) || children(expr).into_iter().any(has_window)
}

/// `query`, lowered, as a query its reader merges into itself, its columns renamed `columns`:
/// refused where it does not merge, outside a job that runs it as a step. Without LIMIT its
/// ORDER BY orders nothing its reader sees.
fn merged<'a>(
    query: Query<'a>,
    written: Vec<SelectItem<'a>>,
    columns: &[Ident<'a>],
) -> Result<Nested<'a>, PlanError> {
    if !merges_table(&query) {
        return Err(PlanError::Unsupported(
            "a CTE or derived table that groups, cuts or windows its rows, outside a query job",
        ));
    }
    let written = renamed(&query, written, columns)?;
    Ok(Nested {
        names: written.iter().map(SelectItem::name).collect(),
        star: query.select.iter().position(|item| item.expr.is_star()),
        query,
        written,
    })
}

/// The SELECT list as written of `query`, lowered, its columns renamed `columns` in order.
fn renamed<'a>(
    query: &Query<'a>,
    written: Vec<SelectItem<'a>>,
    columns: &[Ident<'a>],
) -> Result<Vec<SelectItem<'a>>, PlanError> {
    let star = query.select.iter().any(|item| item.expr.is_star());
    if star && !columns.is_empty() {
        return Err(PlanError::Unsupported(
            "names for the columns of a query of *",
        ));
    }
    if columns.len() > written.len() {
        return Err(PlanError::Invalid("more names than the query has columns"));
    }
    let renamed = written
        .into_iter()
        .enumerate()
        .map(|(at, item)| match columns.get(at) {
            Some(name) => SelectItem {
                alias: Some(*name),
                ..item
            },
            None => item,
        });
    Ok(renamed.collect())
}

#[cfg(test)]
mod tests;
