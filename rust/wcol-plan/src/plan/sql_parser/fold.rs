//! What the planner knows of a query's constants before any row: the text two of them join
//! into, the day or time a text is as a DATE or TIMESTAMP, the number a BOOLEAN is, and whether
//! a comparison of two holds.

use super::plan::{
    exact_number, expr_to_literal, moved, timestamp, Exact, Interval, MICROS_PER_DAY,
};
use super::{BinOp, CastKind, CastType, Expr, PlanError};
use std::borrow::Cow;
use std::cmp::Ordering;
use wcol_data::catalog::TimeUnit;
use wcol_data::date::{days_from_text, shift};
use wcol_predicate::{CmpOp, Literal};

/// `left || right` of two texts, or NULL beside one or another NULL.
pub(super) fn joined<'a>(left: &Expr<'a>, right: &Expr<'a>) -> Option<Expr<'a>> {
    match (left, right) {
        (Expr::Str(left), Expr::Str(right)) => {
            Some(Expr::Str(Cow::Owned(format!("{left}{right}"))))
        }
        (Expr::Str(_), null) | (null, Expr::Str(_)) if null.is_null_literal() => Some(Expr::Null),
        (left, right) if left.is_null_literal() && right.is_null_literal() => Some(Expr::Null),
        _ => None,
    }
}

/// `expr AS to`: a text cast to text is itself, and NULL is of the last type it is cast to that
/// WCOL has a column of.
pub(super) fn cast<'a>(expr: Expr<'a>, to: CastType<'a>) -> Expr<'a> {
    match expr {
        null if null.is_null_literal() => Expr::null_as(to),
        Expr::Str(_) if to.kind == CastKind::Text => expr,
        _ => Expr::Cast {
            expr: Box::new(expr),
            to,
        },
    }
}

/// The day `expr` is, counted from 1970-01-01: `DATE '2020-01-02'`, a text or a time ([`local`])
/// cast to a DATE, or such a day and a whole number of days added to it or taken from it.
pub(super) fn date(expr: &Expr<'_>) -> Option<i64> {
    match expr {
        Expr::Cast { expr, to } if to.kind == CastKind::Date => match expr.as_ref() {
            Expr::Str(text) => day(text),
            time => Some(local(time)?.micros()?.div_euclid(MICROS_PER_DAY)),
        },
        Expr::Binary { op, left, right } => {
            let days = match (op, date(left), date(right)) {
                (BinOp::Add, Some(day), None) => day.checked_add(whole(right)?),
                (BinOp::Add, None, Some(day)) => day.checked_add(whole(left)?),
                (BinOp::Sub, Some(day), None) => day.checked_sub(whole(right)?),
                _ => None,
            };
            // DuckDB fails past them.
            days.filter(|day| (-i64::from(i32::MAX) + 1..i64::from(i32::MAX)).contains(day))
        }
        _ => None,
    }
}

fn whole(expr: &Expr<'_>) -> Option<i64> {
    match expr_to_literal(expr)? {
        Literal::Int(value) => Some(value),
        _ => None,
    }
}

/// The time `expr` is beside one without a time zone ([`time`]): a TIMESTAMPTZ's is that in UTC.
pub(super) fn local(expr: &Expr<'_>) -> Option<Exact> {
    time(expr, false).or_else(|| time(expr, true))
}

/// The seconds from 1970-01-01 that `expr` is: a text cast to a TIMESTAMPTZ if `utc`, and to a
/// TIMESTAMP if not; a TIMESTAMPTZ cast to a TIMESTAMP; or such a time, or a DATE, moved by an
/// INTERVAL.
pub(super) fn time(expr: &Expr<'_>, utc: bool) -> Option<Exact> {
    if let Some((from, by)) = moved(expr) {
        return later(from, by, utc);
    }
    match expr {
        Expr::Cast { expr, to } if to.kind == (CastKind::Timestamp { utc }) => {
            match expr.as_ref() {
                Expr::Str(text) => Some(timestamp(text, utc)?.read_in(TimeUnit::Micros)),
                time if !utc => local(time),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `from` moved `by`, a TIMESTAMPTZ by days and months of UTC. A DATE's midnight makes a TIMESTAMP
/// without a time zone.
fn later(from: &Expr<'_>, by: Interval, utc: bool) -> Option<Exact> {
    let micros = match date(from) {
        Some(days) if !utc => days.checked_mul(MICROS_PER_DAY)?,
        _ => time(from, utc)?.micros()?,
    };
    shift(micros, MICROS_PER_DAY, by.months, by.fixed()?).map(Exact::of_micros)
}

/// Whether `expr` is one value for every row, and none that is NULL.
pub(super) fn is_constant(expr: &Expr<'_>) -> bool {
    expr_to_literal(expr).is_some()
        || date(expr).is_some()
        || [false, true].iter().any(|&utc| time(expr, utc).is_some())
}

/// `expr` as a comparison reads it: `TRUE` is 1 and `FALSE` 0, as a BOOLEAN column holds them.
pub(super) fn operand(expr: Expr<'_>) -> Expr<'_> {
    match &expr {
        Expr::Cast { expr: value, to } if to.kind == CastKind::Boolean => match **value {
            Expr::Int(value @ (0 | 1)) => Expr::Int(value),
            _ => expr,
        },
        _ => expr,
    }
}

/// Whether `expr` may be a number that is a condition: neither a condition already, nor a
/// function, which may be either.
pub(super) fn is_number(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Ident(_)
            | Expr::Qualified { .. }
            | Expr::ColumnOr { .. }
            | Expr::Int(_)
            | Expr::Number(_)
            | Expr::Binary { .. }
            | Expr::Case { .. }
            | Expr::Cast { .. }
            | Expr::Agg { .. }
    )
}

/// `expr` as a condition: DuckDB casts a number to a BOOLEAN, true where it is not 0.
pub(super) fn condition(expr: Expr<'_>) -> Expr<'_> {
    match is_number(&expr) {
        true => Expr::compare(CmpOp::NotEq, operand(expr), Expr::Int(0)),
        false => expr,
    }
}

/// The day of `text`, `YYYY-MM-DD` with any time of that day after it.
fn day(text: &str) -> Option<i64> {
    timestamp(text, false)?;
    days_from_text(text.as_bytes().get(..10)?)
}

/// Whether `left op right` holds of two constants, numbers, texts or days: a text beside a day
/// is read as one, as DuckDB casts it. Neither is NULL.
pub(super) fn holds(op: CmpOp, left: &Expr<'_>, right: &Expr<'_>) -> Result<bool, PlanError> {
    const TYPES: PlanError = PlanError::Unsupported("a comparison of constants of two types");
    let as_day = |expr: &Expr<'_>| match expr {
        Expr::Str(text) => day(text),
        expr => date(expr),
    };
    let zoned = [left, right].iter().any(|expr| time(expr, true).is_some());
    let instant = |expr: &Expr<'_>| match expr {
        Expr::Str(text) => timestamp(text, zoned)?.read_in(TimeUnit::Micros).micros(),
        expr => date(expr).map_or_else(
            || local(expr)?.micros(),
            |days| days.checked_mul(MICROS_PER_DAY),
        ),
    };
    let order = if local(left).is_some() || local(right).is_some() {
        (instant(left).ok_or(TYPES)?).cmp(&instant(right).ok_or(TYPES)?)
    } else if date(left).is_some() || date(right).is_some() {
        as_day(left).ok_or(TYPES)?.cmp(&as_day(right).ok_or(TYPES)?)
    } else {
        match (expr_to_literal(left), expr_to_literal(right)) {
            (Some(Literal::Text(left)), Some(Literal::Text(right))) => left.cmp(&right),
            _ => numbers(left, right).ok_or(TYPES)?,
        }
    };
    Ok(op.holds(order))
}

/// How two number literals stand, by their digits, or as doubles beside one written with an
/// exponent, which DuckDB reads as a DOUBLE. `None` of another literal, or past `i128`.
fn numbers(left: &Expr<'_>, right: &Expr<'_>) -> Option<Ordering> {
    if is_double(left) || is_double(right) {
        return double(left)?.partial_cmp(&double(right)?);
    }
    exact_number(left)?.order(exact_number(right)?)
}

/// Whether a DOUBLE among the numbers of `expr` makes it one.
pub(super) fn is_double(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Number(number) => number.is_double(),
        Expr::Binary { left, right, .. } => is_double(left) || is_double(right),
        _ => false,
    }
}

fn double(expr: &Expr<'_>) -> Option<f64> {
    match expr_to_literal(expr)? {
        Literal::Int(value) => Some(value as f64),
        Literal::Float(bits) => Some(f64::from_bits(bits)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::Number;

    fn text(text: &str) -> Expr<'_> {
        Expr::Str(text.into())
    }

    fn number(text: &str) -> Expr<'_> {
        Expr::Number(Number::Written(text))
    }

    fn date_of(day: &str) -> Expr<'_> {
        Expr::cast(text(day), "DATE")
    }

    fn local(time: &str) -> Expr<'_> {
        Expr::cast(text(time), "TIMESTAMP")
    }

    fn instant(time: &str) -> Expr<'_> {
        Expr::cast(text(time), "TIMESTAMPTZ")
    }

    #[test]
    fn a_text_cast_to_a_date_is_its_day() {
        assert_eq!(date(&date_of("1970-01-02")), Some(1));
        let moved = |op, by| date(&Expr::binary(op, date_of("1970-01-02"), by));
        assert_eq!(moved(BinOp::Add, Expr::Int(7)), Some(8));
        assert_eq!(moved(BinOp::Sub, Expr::Int(7)), Some(-6));
        assert_eq!(moved(BinOp::Sub, Expr::Int(1 << 31)), None);
        assert_eq!(moved(BinOp::Mul, Expr::Int(7)), None);
        assert_eq!(moved(BinOp::Sub, date_of("1970-01-02")), None);
        assert_eq!(date(&date_of("1969-12-31 23:59:59")), Some(-1));
        for other in ["1970-13-01", "1970-1-2", "1970-01-02x", ""] {
            assert_eq!(date(&date_of(other)), None, "{other:?}");
        }
        assert_eq!(date(&text("1970-01-02")), None);
    }

    /// Numbers compare as numbers, texts by their bytes, and a text beside a day as one.
    #[test]
    fn two_constants_compare_as_their_types_do() {
        use CmpOp::{Eq, Gt, Lt, LtEq, NotEq};
        for (left, op, right, expected) in [
            (Expr::Int(1), Eq, Expr::Int(1), true),
            (Expr::Int(1), Lt, number("1.5"), true),
            (number("2.0"), NotEq, Expr::Int(2), false),
            // Two DECIMALs that one double is nearest to, and a DOUBLE beside one.
            (number("0.1"), Lt, number("0.10000000000000000001"), true),
            (
                Expr::Int(9007199254740993),
                Eq,
                number("9007199254740992.0"),
                false,
            ),
            (
                Expr::Int(9007199254740993),
                Eq,
                number("9007199254740992e0"),
                true,
            ),
            (text("a"), Gt, text("B"), true),
            (date_of("2020-01-02"), LtEq, date_of("2020-01-01"), false),
            (date_of("2020-01-02"), Eq, text("2020-01-02 00:00:00"), true),
            // A DATE and a TIMESTAMP beside a TIMESTAMPTZ are times of UTC.
            (
                date_of("2020-01-02"),
                Eq,
                instant("2020-01-02 01:00:00+01"),
                true,
            ),
            (
                local("2020-01-02 00:00:01"),
                Gt,
                instant("2020-01-02"),
                true,
            ),
            (
                instant("2020-01-02"),
                Lt,
                text("2020-01-02 00:00:00-01"),
                true,
            ),
        ] {
            let found = holds(op, &left, &right);
            assert_eq!(found, Ok(expected), "{left:?} {op:?} {right:?}");
        }
        for (left, right) in [
            (Expr::Int(1), text("1")),
            (date_of("2020-01-02"), Expr::Int(1)),
            (date_of("2020-01-02"), text("2020-1-2")),
        ] {
            assert!(holds(Eq, &left, &right).is_err(), "{left:?} {right:?}");
        }
    }

    #[test]
    fn texts_join_and_a_null_makes_null() {
        assert_eq!(joined(&text("a"), &text("%")), Some(text("a%")));
        assert_eq!(joined(&text("a"), &Expr::Null), Some(Expr::Null));
        assert_eq!(joined(&text("a"), &Expr::Int(1)), None);
        let [day, words] = ["DATE", "VARCHAR"].map(|to| cast(Expr::Null, CastType::named(to)));
        assert_eq!(cast(words, CastType::named("DATE")), day);
        assert_eq!(day, Expr::cast(Expr::Null, "DATE"));
        assert_eq!(cast(text("a"), CastType::named("VARCHAR")), text("a"));
    }
}
