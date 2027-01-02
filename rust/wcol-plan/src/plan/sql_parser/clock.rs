//! What a query reads of the clock: `CURRENT_DATE`, `CURRENT_TIMESTAMP` and their like, each the
//! constant it is when the query's job was accepted, whichever of its graphs or attempts asks.

use super::inline::{date, timestamp};
use super::lower::same_name;
use super::plan::{output_name, PlanError, MICROS_PER_DAY};
use super::unnest::reads;
use super::walk::{exprs, exprs_mut, visit_mut, visit_queries};
use super::{Expr, Ident, Name, Names, SelectItem, Source, TableShape, Written};
use wcol_data::date::days_from_civil;

/// An instant of the years 1 to 9999: microseconds from 1970-01-01, UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobTime(i64);

impl JobTime {
    pub fn of_micros(micros: i64) -> Option<Self> {
        let [first, end] = [1, 10_000].map(|year| days_from_civil(year, 1, 1) * MICROS_PER_DAY);
        (first..end).contains(&micros).then_some(Self(micros))
    }
}

/// What a query may read of the clock.
#[derive(Clone, Copy, PartialEq)]
enum Reading {
    Date,
    Timestamp { utc: bool },
}

impl Reading {
    /// What `expr` reads: DuckDB has a few of its names as words, and others as calls.
    fn of(expr: &Expr<'_>) -> Option<Self> {
        const INSTANT: Reading = Reading::Timestamp { utc: true };
        const LOCAL: Reading = Reading::Timestamp { utc: false };
        const WORDS: &[(&str, Reading)] = &[
            ("current_date", Reading::Date),
            ("current_timestamp", INSTANT),
            ("localtimestamp", LOCAL),
        ];
        const CALLS: &[(&str, Reading)] = &[
            ("current_date", Reading::Date),
            ("today", Reading::Date),
            ("now", INSTANT),
            ("get_current_timestamp", INSTANT),
            ("transaction_timestamp", INSTANT),
            ("current_localtimestamp", LOCAL),
        ];
        let (name, names) = match expr {
            Expr::Name(Name::Bare(name)) => (name, WORDS),
            Expr::Call { name, args, .. } if args.is_empty() => (name, CALLS),
            _ => return None,
        };
        let known = names.iter().find(|(own, _)| same_name(Ident(own), *name));
        known.map(|(_, reading)| *reading)
    }

    fn at<'a>(self, JobTime(micros): JobTime) -> Expr<'a> {
        match self {
            Self::Date => date(micros),
            Self::Timestamp { utc } => timestamp(micros, utc),
        }
    }
}

/// Make each reading of the clock in `query`, as parsed, and in the queries it nests, the constant
/// it is at `now`: refused if the host gave none. A SELECT item without an alias is named in
/// `names`, where there are any, as the query wrote it. A word that is also a column's name, or
/// another value's, is left as that name.
pub fn set_clock<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    now: Option<JobTime>,
    names: Option<&'a Names>,
) -> Result<(), PlanError> {
    let mut given = Vec::new();
    visit_queries(query, &mut |query| names_given(query, &mut given));
    let columns = || tables.iter().flat_map(|table| &table.columns);
    let is_name = |expr: &Expr<'a>| {
        matches!(expr, Expr::Name(Name::Bare(word))
            if given.iter().any(|name| same_name(*name, *word))
                || columns().any(|name| same_name(Ident(name), *word)))
    };
    // Few words are the clock's, and a table may have many columns to compare one with.
    let reading = |expr: &Expr<'a>| Reading::of(expr).filter(|_| !is_name(expr));
    let mut without_clock = false;
    visit_queries(query, &mut |query| {
        name_as_written(query, names, &|expr| reading(expr).is_some());
        for expr in exprs_mut(query) {
            visit_mut(expr, &mut |expr| {
                match (reading(expr), now) {
                    (None, _) => {}
                    (Some(reading), Some(now)) => *expr = reading.at(now),
                    (Some(_), None) => without_clock = true,
                }
                true
            });
        }
    });
    match without_clock {
        true => Err(PlanError::Unsupported(
            "CURRENT_DATE, CURRENT_TIMESTAMP or NOW() where the host gives no time",
        )),
        false => Ok(()),
    }
}

/// Name each SELECT item of `query` that has no alias and holds what `is` is, which is about to be
/// written over, in `names`, where there are any: as the query wrote it.
pub(super) fn name_as_written<'a>(
    query: &mut Written<'a>,
    names: Option<&'a Names>,
    is: &impl Fn(&Expr<'a>) -> bool,
) {
    for item in &mut query.select {
        if item.alias.is_none() && reads(&item.expr, is) {
            item.alias = names.map(|names| names.add(output_name(&item.expr)));
        }
    }
}

/// Whether `query`, as parsed, or a query it nests reads the clock, or a column so named.
pub fn reads_clock(query: &mut Written<'_>) -> bool {
    let mut found = false;
    visit_queries(query, &mut |query| {
        let is_reading = |expr: &Expr<'_>| Reading::of(expr).is_some();
        found |= exprs(query)
            .into_iter()
            .any(|expr| reads(expr, &is_reading));
    });
    found
}

/// The names `query` gives its columns, and those it reads: but for an alias of the same reading.
fn names_given<'a>(query: &Written<'a>, given: &mut Vec<Ident<'a>>) {
    let own = |item: &SelectItem<'a>| {
        let alias = item.alias?;
        let same = Reading::of(&item.expr)
            .is_some_and(|own| Reading::of(&Expr::Name(Name::Bare(alias))) == Some(own));
        (!same).then_some(alias)
    };
    given.extend(query.select.iter().filter_map(own));
    given.extend(query.from.with.iter().flat_map(|cte| &cte.columns));
    let mut sources = vec![&query.from.source];
    while let Some(source) = sources.pop() {
        match source {
            Source::Join(join) => sources.extend([&join.left.source, &join.right.source]),
            Source::Nested { columns, .. } => given.extend(columns),
            Source::Named(_) | Source::SetOp(_) | Source::Made(_) | Source::OneRow => {}
        }
    }
}

#[cfg(test)]
mod tests;
