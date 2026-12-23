//! What the planner knows of a query's constants before any row: the text two of them join
//! into, the day a text is as a DATE, and whether a comparison of two holds.

use super::plan::{casts_to_text, date_days, exact_number, expr_to_literal, timestamp};
use super::{BinOp, Expr, Ident, PlanError};
use std::borrow::Cow;
use std::cmp::Ordering;
use wcol_predicate::{CmpOp, Literal};

/// `left || right` of two texts, or NULL beside one or another NULL.
pub(super) fn joined<'a>(left: &Expr<'a>, right: &Expr<'a>) -> Option<Expr<'a>> {
    match (left, right) {
        (Expr::Str(left), Expr::Str(right)) => {
            Some(Expr::Str(Cow::Owned(format!("{left}{right}"))))
        }
        (Expr::Null, Expr::Str(_) | Expr::Null) | (Expr::Str(_), Expr::Null) => Some(Expr::Null),
        _ => None,
    }
}

/// `expr AS to`: itself where it is NULL, or a text cast to text.
pub(super) fn cast<'a>(expr: Expr<'a>, to: Ident<'a>) -> Expr<'a> {
    match expr {
        Expr::Null => expr,
        Expr::Str(_) if casts_to_text(to) => expr,
        _ => Expr::Cast {
            expr: Box::new(expr),
            to,
        },
    }
}

/// The day `expr` is, counted from 1970-01-01: `DATE '2020-01-02'`, or a text cast to a DATE.
pub(super) fn date(expr: &Expr<'_>) -> Option<i64> {
    match expr {
        Expr::Cast { expr, to } if to.0.eq_ignore_ascii_case("date") => match expr.as_ref() {
            Expr::Str(text) => day(text),
            _ => None,
        },
        _ => None,
    }
}

/// The day of `text`, `YYYY-MM-DD` with any time of that day after it.
fn day(text: &str) -> Option<i64> {
    timestamp(text, false)?;
    date_days(text.get(..10)?)
}

/// Whether `left op right` holds of two constants, numbers, texts or days: a text beside a day
/// is read as one, as DuckDB casts it. Neither is NULL.
pub(super) fn holds(op: CmpOp, left: &Expr<'_>, right: &Expr<'_>) -> Result<bool, PlanError> {
    const TYPES: PlanError = PlanError::Unsupported("a comparison of constants of two types");
    let as_day = |expr: &Expr<'_>| match expr {
        Expr::Str(text) => day(text),
        expr => date(expr),
    };
    let order = if date(left).is_some() || date(right).is_some() {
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

fn is_double(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Number(text) => text.contains(['e', 'E']),
        // A literal negated.
        Expr::Binary {
            op: BinOp::Sub,
            right,
            ..
        } => is_double(right),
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

    fn text(text: &str) -> Expr<'_> {
        Expr::Str(text.into())
    }

    fn date_of(day: &str) -> Expr<'_> {
        cast(text(day), Ident("DATE"))
    }

    #[test]
    fn a_text_cast_to_a_date_is_its_day() {
        assert_eq!(date(&date_of("1970-01-02")), Some(1));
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
            (Expr::Int(1), Lt, Expr::Number("1.5"), true),
            (Expr::Number("2.0"), NotEq, Expr::Int(2), false),
            // Two DECIMALs that one double is nearest to, and a DOUBLE beside one.
            (
                Expr::Number("0.1"),
                Lt,
                Expr::Number("0.10000000000000000001"),
                true,
            ),
            (
                Expr::Int(9007199254740993),
                Eq,
                Expr::Number("9007199254740992.0"),
                false,
            ),
            (
                Expr::Int(9007199254740993),
                Eq,
                Expr::Number("9007199254740992e0"),
                true,
            ),
            (text("a"), Gt, text("B"), true),
            (date_of("2020-01-02"), LtEq, date_of("2020-01-01"), false),
            (date_of("2020-01-02"), Eq, text("2020-01-02 00:00:00"), true),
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
        assert_eq!(cast(Expr::Null, Ident("DATE")), Expr::Null);
        assert_eq!(cast(text("a"), Ident("VARCHAR")), text("a"));
    }
}
