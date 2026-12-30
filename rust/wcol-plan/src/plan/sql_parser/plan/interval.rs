//! DuckDB's INTERVAL, a constant added to or taken from a DATE or TIMESTAMP. The parser reads
//! `INTERVAL '1 year'` and `INTERVAL 5 DAY` as their text cast to an INTERVAL.

use super::PlanError;
use crate::plan::sql_parser::{BinOp, CastKind, Expr};

/// The microseconds of a day.
pub(in crate::plan::sql_parser) const DAY: i64 = 86_400_000_000;

/// The refusal of a text that is no interval WCOL reads.
const UNREAD: PlanError = PlanError::Unsupported(
    "an INTERVAL but of whole numbers of microseconds to millennia, such as '1 year -2 days'",
);
/// The refusal of an interval that is not added to or taken from anything it can be.
pub(super) const ALONE: PlanError =
    PlanError::Unsupported("an INTERVAL but added to or taken from a DATE or TIMESTAMP");

/// Months, days and microseconds, which DuckDB keeps apart: a month and a day are of no one
/// length.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::plan::sql_parser) struct Interval {
    pub(in crate::plan::sql_parser) months: i32,
    pub(in crate::plan::sql_parser) days: i32,
    pub(in crate::plan::sql_parser) micros: i64,
}

impl Interval {
    fn negated(self) -> Option<Self> {
        Some(Self {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            micros: self.micros.checked_neg()?,
        })
    }

    /// Its days and the rest, in microseconds: what moves a time once its months have.
    pub(in crate::plan::sql_parser) fn fixed(self) -> Option<i64> {
        i64::from(self.days)
            .checked_mul(DAY)?
            .checked_add(self.micros)
    }

    /// `text`, pairs of a whole number and a unit.
    fn read(text: &str) -> Option<Self> {
        let mut words = text.split_ascii_whitespace().peekable();
        words.peek()?;
        let mut sum = Self::default();
        while let Some(count) = words.next() {
            let digits = count.strip_prefix('-').unwrap_or(count);
            if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let count: i64 = count.parse().ok()?;
            let (months, days, micros) = unit(words.next()?)?;
            let add = |sum: i32, of: i64| {
                let more = count.checked_mul(of)?;
                sum.checked_add(i32::try_from(more).ok()?)
            };
            sum.months = add(sum.months, months)?;
            sum.days = add(sum.days, days)?;
            sum.micros = sum.micros.checked_add(count.checked_mul(micros)?)?;
        }
        Some(sum)
    }
}

/// The months, days and microseconds of one of the unit `name` names, in the singular or not.
pub(in crate::plan::sql_parser) fn unit(name: &str) -> Option<(i64, i64, i64)> {
    let name = name.to_ascii_lowercase();
    let name = match name.as_str() {
        "centuries" => "century",
        "millennia" => "millennium",
        // DuckDB reads `millenniums`, but not this.
        "centurys" => return None,
        name => name.strip_suffix('s').unwrap_or(name),
    };
    Some(match name {
        "microsecond" => (0, 0, 1),
        "millisecond" => (0, 0, 1_000),
        "second" => (0, 0, 1_000_000),
        "minute" => (0, 0, 60_000_000),
        "hour" => (0, 0, 3_600_000_000),
        "day" => (0, 1, 0),
        "week" => (0, 7, 0),
        "month" => (1, 0, 0),
        "quarter" => (3, 0, 0),
        "year" => (12, 0, 0),
        "decade" => (120, 0, 0),
        "century" => (1_200, 0, 0),
        "millennium" => (12_000, 0, 0),
        _ => return None,
    })
}

/// What `expr` writes, if it is a text cast to an INTERVAL: `None` within where WCOL cannot
/// read the text.
pub(in crate::plan::sql_parser) fn written(expr: &Expr<'_>) -> Option<Option<Interval>> {
    match expr {
        Expr::Cast { expr, to } if to.kind == CastKind::Interval => Some(match expr.as_ref() {
            Expr::Str(text) => Interval::read(text),
            _ => None,
        }),
        _ => None,
    }
}

/// Whether an INTERVAL is a side of `expr`, arithmetic.
pub(super) fn beside(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Binary { left, right, .. }
        if written(left).is_some() || written(right).is_some())
}

/// Why `expr`, an INTERVAL or arithmetic with one that nothing took, is refused.
pub(super) fn refusal(expr: &Expr<'_>) -> PlanError {
    let unread = |expr| written(expr) == Some(None);
    match expr {
        Expr::Binary { left, right, .. } if unread(left) || unread(right) => UNREAD,
        expr if unread(expr) => UNREAD,
        _ => ALONE,
    }
}

/// `time + INTERVAL`, `INTERVAL + time` or `time - INTERVAL`: the time, and what is added.
pub(in crate::plan::sql_parser) fn moved<'e, 'a>(
    expr: &'e Expr<'a>,
) -> Option<(&'e Expr<'a>, Interval)> {
    let Expr::Binary { op, left, right } = expr else {
        return None;
    };
    let read = |expr| written(expr).flatten();
    match (op, read(left), read(right)) {
        (BinOp::Add, None, Some(by)) => Some((left, by)),
        (BinOp::Add, Some(by), None) => Some((right, by)),
        (BinOp::Sub | BinOp::Neg, None, Some(by)) => Some((left, by.negated()?)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_the_interval_duckdb_reads() {
        let of = |months, days, micros| {
            Some(Interval {
                months,
                days,
                micros,
            })
        };
        for (text, expected) in [
            ("5 DAY", of(0, 5, 0)),
            ("1 year 2 months -3 days", of(14, -3, 0)),
            ("2 quarters 1 week", of(6, 7, 0)),
            ("1 millennia 1 century", of(13_200, 0, 0)),
            ("-1 hour 2 minutes", of(0, 0, -3_480_000_000)),
            ("3 milliseconds 4 microseconds", of(0, 0, 3_004)),
            ("", None),
            ("1", None),
            ("day", None),
            ("1.5 day", None),
            ("+1 day", None),
            ("1 day ago", None),
            ("1 mon", None),
            ("1 millenniums", of(12_000, 0, 0)),
            ("1 centurys", None),
            ("01:02:03", None),
            ("3000000000 days", None),
        ] {
            assert_eq!(Interval::read(text), expected, "{text:?}");
        }
    }
}
