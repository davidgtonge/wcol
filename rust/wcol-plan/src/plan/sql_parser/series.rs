//! `generate_series` and `range`: numbers, or times, that count on by a step.

use super::plan::{interval, output_name, MICROS_PER_DAY};
use super::unnest::reads;
use super::values::written;
use super::walk::{children, children_mut, visit_mut, visit_queries};
use super::{
    CastKind, Expr, Ident, MadeRows, Name, Names, PlanError, SelectItem, Source, Stem, Value,
    Written,
};
use wcol_data::date::{days_from_text, shift};

/// The calls of `generate_series` or `range` that a query reads as a table of one column.
#[derive(Debug, Clone, PartialEq)]
pub struct Series<'a> {
    /// What DuckDB names its column, or [`Stem::Unnest`] of a SELECT without FROM.
    pub name: Ident<'a>,
    /// How DuckDB names the call in a SELECT without FROM.
    call: Option<String>,
    from: Expr<'a>,
    to: Expr<'a>,
    step: Expr<'a>,
    /// Whether `to` may be one of them.
    closed: bool,
}

const UNWRITTEN: PlanError = PlanError::Unsupported(
    "a generate_series or range of anything but whole numbers, or dates and times by an INTERVAL, \
     written in the query",
);

impl<'a> Series<'a> {
    /// The series `call` is, `generate_series(...)` or `range(...)`, or UNNEST of one.
    pub(super) fn of(call: &Expr<'a>) -> Option<Self> {
        match call {
            Expr::Call { name, args, .. } if name.0.eq_ignore_ascii_case("unnest") => {
                let [list] = &args[..] else {
                    return None;
                };
                let name = Ident("unnest");
                Self::list(list).map(|series| Self { name, ..series })
            }
            _ => Self::list(call),
        }
    }

    /// The series `call` is, `generate_series(...)` or `range(...)`: a list, which UNNEST takes.
    fn list(call: &Expr<'a>) -> Option<Self> {
        let Expr::Call { name, args, .. } = call else {
            return None;
        };
        let is = |word: &str| name.0.eq_ignore_ascii_case(word);
        let (name, closed) = match () {
            () if is("generate_series") => (Ident("generate_series"), true),
            () if is("range") => (Ident("range"), false),
            () => return None,
        };
        let (from, to, step) = match &args[..] {
            [to] => (Expr::Int(0), to.clone(), Expr::Int(1)),
            [from, to] => (from.clone(), to.clone(), Expr::Int(1)),
            [from, to, step] => (from.clone(), to.clone(), step.clone()),
            _ => return None,
        };
        Some(Self {
            name,
            call: None,
            from,
            to,
            step,
            closed,
        })
    }

    /// Takes the one `UNNEST(series)` from the items of a SELECT without FROM, each to read its
    /// column instead. DuckDB computes aggregates and windows before it unnests, so a list with
    /// one is left as it is, and refused as any call of a function WCOL does not know.
    pub(super) fn take(select: &mut [SelectItem<'a>]) -> Option<Self> {
        if select.iter().any(|item| has_computed_first(&item.expr)) {
            return None;
        }
        select.iter_mut().find_map(|item| take(&mut item.expr))
    }

    /// The expressions that say what it counts.
    pub(super) fn exprs(&self) -> impl Iterator<Item = &Expr<'a>> {
        [&self.from, &self.to, &self.step].into_iter()
    }

    pub(super) fn exprs_mut(&mut self) -> impl Iterator<Item = &mut Expr<'a>> {
        [&mut self.from, &mut self.to, &mut self.step].into_iter()
    }

    /// Whether it is of times, by an INTERVAL, and not of numbers.
    pub(super) fn is_of_times(&self) -> bool {
        interval(&self.step).is_some()
    }

    /// The type of its values, and each in turn, times in microseconds: more than its caller may
    /// have room for.
    pub fn values(&self) -> Result<(CastKind, impl Iterator<Item = i64> + Clone), PlanError> {
        let kind = match self.is_of_times() {
            true => CastKind::Timestamp { utc: false },
            false => CastKind::Int64,
        };
        let end = |expr| match (written(expr), kind) {
            (Ok(Value::Int(value)), CastKind::Int64) => Some(value),
            (Ok(Value::Date(day)), CastKind::Timestamp { .. }) => {
                days_from_text(day.as_bytes())?.checked_mul(MICROS_PER_DAY)
            }
            (Ok(Value::Timestamp { micros, utc: false }), CastKind::Timestamp { .. }) => {
                Some(micros)
            }
            _ => None,
        };
        let (from, to) = (end(&self.from), end(&self.to));
        let (from, to) = from.zip(to).ok_or(UNWRITTEN)?;
        // A step is a month's and a fixed one, which are not of one length.
        let (months, add) = match interval(&self.step) {
            Some(by) => by.and_then(|by| Some((by.months, by.fixed()?))),
            None => end(&self.step).map(|step| (0, step)),
        }
        .ok_or(UNWRITTEN)?;
        let falls = match (i64::from(months).signum(), add.signum()) {
            (0, 0) => return Err(PlanError::Invalid("a series with a step of 0")),
            (0 | 1, 0 | 1) => false,
            (0 | -1, 0 | -1) => true,
            _ => return Err(PlanError::Unsupported("an INTERVAL both on and back")),
        };
        let closed = self.closed;
        let within = move |at: &i64| match falls {
            false => *at < to || closed && *at == to,
            true => *at > to || closed && *at == to,
        };
        // Each is a step from the one before, not from the first: a month from the 31st is the
        // 29th, and from there on the 29th.
        let next = move |at: &i64| shift(*at, MICROS_PER_DAY, months, add);
        let values = std::iter::successors(Some(from), next).take_while(within);
        Ok((kind, values))
    }
}

/// Whether `expr` holds what DuckDB computes before it unnests a list.
fn has_computed_first(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Agg { .. } | Expr::Window(_))
        || children(expr).into_iter().any(has_computed_first)
}

/// The first `UNNEST(series)` that `expr` computes from, which then reads its column.
fn take<'a>(expr: &mut Expr<'a>) -> Option<Series<'a>> {
    if let Some(series) = Series::of(expr).filter(|series| series.name.0 == "unnest") {
        let call = Some(output_name(expr));
        let name = Stem::Unnest.name();
        *expr = Expr::Name(Name::Bare(name));
        return Some(Series {
            name,
            call,
            ..series
        });
    }
    children_mut(expr).into_iter().find_map(take)
}

/// Name, in `names`, each SELECT item of `query` and of those it nests that [`Series::take`] made
/// read a column, and that has no alias, as DuckDB names what the query wrote.
pub fn name_unnested<'a>(query: &mut Written<'a>, names: &'a Names) {
    let is_column = |expr: &Expr<'_>| *expr == Expr::Name(Name::Bare(Stem::Unnest.name()));
    visit_queries(query, &mut |query| {
        let Source::Nested { query: made, .. } = &query.from.source else {
            return;
        };
        let Source::Made(MadeRows::Series(Series {
            call: Some(call), ..
        })) = &made.from.source
        else {
            return;
        };
        let call = names.add(call.clone());
        for item in &mut query.select {
            if item.alias.is_none() && reads(&item.expr, &is_column) {
                let mut written = item.expr.clone();
                visit_mut(&mut written, &mut |expr| {
                    if is_column(expr) {
                        *expr = Expr::Name(Name::Bare(call));
                    }
                    true
                });
                item.alias = Some(names.add(output_name(&written)));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_query;

    /// The series that `SELECT call` takes from it, if it does.
    fn taken(call: &str) -> Option<String> {
        let sql = format!("SELECT {call}");
        let query = parse_query(&sql).ok()?;
        let made = format!("{:?}", query.from);
        made.contains("Series(")
            .then(|| format!("{:?}", query.select))
    }

    fn values(call: &str) -> Result<Vec<i64>, PlanError> {
        let sql = format!("SELECT {call}");
        let query = parse_query(&sql).unwrap();
        let series = Series::of(&query.select[0].expr).unwrap();
        Ok(series.values()?.1.take(5).collect())
    }

    /// `range` leaves its end out, and `generate_series` has it in, going either way.
    #[test]
    fn a_series_counts_on_by_its_step() {
        let days = |days: &[i64]| Ok(days.iter().map(|day| day * MICROS_PER_DAY).collect());
        for (call, counted) in [
            ("range(3)", Ok(vec![0, 1, 2])),
            ("generate_series(1, 5, 2)", Ok(vec![1, 3, 5])),
            ("range(1, 5, 2)", Ok(vec![1, 3])),
            ("generate_series(5, 1, -2)", Ok(vec![5, 3, 1])),
            ("range(5, 1, -2)", Ok(vec![5, 3])),
            ("range(5, 1)", Ok(vec![])),
            ("range(-1000000000000)", Ok(vec![])),
            ("range(9000000000000000000)", Ok(vec![0, 1, 2, 3, 4])),
            (
                "generate_series(9223372036854775806, 9223372036854775807)",
                Ok(vec![i64::MAX - 1, i64::MAX]),
            ),
            (
                "generate_series(DATE '1970-01-31', DATE '1970-03-31', INTERVAL 1 MONTH)",
                days(&[30, 58, 86]),
            ),
            (
                "range(TIMESTAMP '1970-01-03', DATE '1970-01-01', INTERVAL '-1 day')",
                days(&[2, 1]),
            ),
        ] {
            assert_eq!(values(call), counted, "{call}");
        }
        // UNNEST takes a list, and one has given its values as rows.
        let nested = parse_query("SELECT UNNEST(UNNEST(range(3)))").unwrap();
        assert_eq!(Series::of(&nested.select[0].expr), None);
        for call in [
            "range(1, 2, 0)",
            "range(1.5)",
            "range(x)",
            "range(NULL)",
            "range(DATE '1970-01-01', DATE '1970-01-03')",
            "range(1, 3, INTERVAL 1 DAY)",
            "range(DATE '1970-01-01', DATE '1970-01-03', 1)",
            "range(DATE '1970-01-01', DATE '1970-01-03', INTERVAL '1 month -1 day')",
            "range(TIMESTAMPTZ '1970-01-01', TIMESTAMPTZ '1970-01-03', INTERVAL 1 DAY)",
        ] {
            assert!(values(call).is_err(), "{call}");
        }
    }

    #[test]
    fn an_unnest_without_from_names_its_items_as_duckdb_does() {
        let of = |sql| {
            let names = Box::leak(Box::default());
            let mut query = parse_query(sql).unwrap();
            name_unnested(&mut query, names);
            query.select[0].alias.map(|alias| alias.0)
        };
        for (sql, name) in [
            ("SELECT UNNEST(range(3))", Some("unnest(\"range\"(3))")),
            (
                "SELECT 2 * unnest(RANGE(-1, 3))",
                Some("(2 * unnest(\"range\"(-1, 3)))"),
            ),
            (
                "SELECT UNNEST(generate_series(1, 2))",
                Some("unnest(generate_series(1, 2))"),
            ),
            ("SELECT UNNEST(range(3)) AS n", Some("n")),
            (
                "SELECT -UNNEST(range(3))",
                Some("(-(unnest(\"range\"(3))))"),
            ),
            ("SELECT 7, UNNEST(range(3))", None),
            ("SELECT unnest FROM UNNEST(range(3))", None),
        ] {
            assert_eq!(of(sql), name, "{sql}");
        }
    }

    /// DuckDB computes aggregates and windows over the one row, before it unnests.
    #[test]
    fn an_unnest_without_from_is_its_items_column() {
        let items = |sql: &str| Some(format!("{:?}", parse_query(sql).unwrap().select));
        assert_eq!(
            taken("CAST(UNNEST(range(3)) AS DOUBLE) AS a, 7 AS b"),
            items("SELECT CAST(\"#unnest\" AS DOUBLE) AS a, 7 AS b")
        );
        for call in [
            "range(3)",
            "UNNEST(x)",
            "SUM(UNNEST(range(3)))",
            "UNNEST(range(3)), COUNT(*)",
            "UNNEST(range(3)), ROW_NUMBER() OVER ()",
            "UNNEST(range(3)) AS a WHERE a > 1",
            "UNNEST(range(3)) AS a GROUP BY a",
            "UNNEST(range(3)) AS a QUALIFY a > 1",
            "UNNEST(range(3)) FROM t",
        ] {
            assert_eq!(taken(call), None, "{call}");
        }
    }
}
