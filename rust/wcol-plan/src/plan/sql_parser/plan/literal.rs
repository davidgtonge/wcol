//! A literal as the scan compares it with a column.

use super::exact::{decimal, exact_number, time_of_day, timestamp, Exact, Scaled};
use super::{fold, moved, Columns, PlanError, TYPED};
use crate::plan::sql_parser::{BinOp, Expr, Number};
use wcol_data::catalog::ColumnKind;
use wcol_data::date::days_from_text;
use wcol_exec::program::compute::Type;
use wcol_exec::program::result_columns::Print;
use wcol_predicate::float_key::float_text_literal;
use wcol_predicate::Literal;

/// A literal, kept exact: an integer above 2^53 must not round through `f64`. Integers a query
/// adds, subtracts or multiplies are their result's literal ([`folded`]), so a scan skips row
/// groups by it as by one written out.
pub(in crate::plan::sql_parser) fn expr_to_literal(expr: &Expr<'_>) -> Option<Literal> {
    match expr {
        Expr::Int(value) => Some(Literal::Int(*value)),
        Expr::Ints(bits) => Some(Literal::Ints(bits.clone())),
        Expr::Number(number) => number.double().map(Literal::float),
        Expr::Str(value) => Some(Literal::Text(value.to_string())),
        Expr::Binary { op, left, right } => match (op, left.as_ref(), right.as_ref()) {
            (BinOp::Sub | BinOp::Neg, Expr::Int(0), Expr::Int(value)) => {
                value.checked_neg().map(Literal::Int)
            }
            // A subquery's DECIMAL negated is a DECIMAL's arithmetic.
            (BinOp::Sub | BinOp::Neg, Expr::Int(0), Expr::Number(number))
                if !matches!(number, Number::Scaled { .. }) =>
            {
                // Only a DOUBLE's zero has a sign.
                let negated = *op == BinOp::Neg && number.is_double();
                let zero = if negated { -0.0 } else { 0.0 };
                number.double().map(|value| Literal::float(zero - value))
            }
            _ => folded(expr, left, right).map(Literal::Int),
        },
        _ => None,
    }
}

/// The integer `expr`, arithmetic of `left` and `right`, is, where DuckDB types it as it would
/// that literal: INTEGER where both sides are and the result fits one, BIGINT where a side and the
/// result are past it. Any other is computed, where an overflow fails as DuckDB's does.
fn folded(expr: &Expr<'_>, left: &Expr<'_>, right: &Expr<'_>) -> Option<i64> {
    let (Literal::Int(left), Literal::Int(right)) =
        (expr_to_literal(left)?, expr_to_literal(right)?)
    else {
        return None;
    };
    let value = exact_number(expr)?.at(0).value()?;
    let integer = |value| i32::try_from(value).is_ok();
    (integer(value) == (integer(left) && integer(right))).then_some(value)
}

/// A literal as the scan compares it with a column.
pub(super) enum ColumnLiteral {
    /// As [`literal_for_column`] reads it, for a plain column.
    Plain(Literal),
    /// In the units of a column printing its own way, or a DECIMAL beside whole numbers.
    Scaled(Scaled),
}

/// Literal `value` against `column`: a DECIMAL's number, or a DATE's, TIME's or TIMESTAMP's
/// text, in the column's units; a DECIMAL against whole numbers, exact, as a double holds not all
/// of either; for any other plain column, as [`literal_for_column`] reads it. A UUID's text is
/// refused: a literal holds text, and a UUID column its raw bytes.
pub(super) fn column_literal(
    value: &Expr<'_>,
    column: u32,
    cols: &Columns<'_, '_>,
) -> Result<ColumnLiteral, PlanError> {
    let text = |expected| match value {
        Expr::Str(text) => Ok(text.as_ref()),
        _ => Err(PlanError::LiteralType(expected)),
    };
    let typed = |exact: Option<Exact>, digits, expected| {
        let exact = exact.ok_or(PlanError::LiteralType(expected))?;
        Ok(ColumnLiteral::Scaled(exact.at(digits)))
    };
    let date = fold::date(value);
    match cols.print(column) {
        Print::Plain | Print::Boolean => {
            if let (Some(days), Some(ColumnKind::Number)) = (date, cols.kind(column)) {
                return Ok(ColumnLiteral::Plain(Literal::Int(days)));
            }
            if let Some(decimal) = decimal(value) {
                if cols.ty(column) == Some(Type::Int) {
                    return Ok(ColumnLiteral::Scaled(decimal.at(0)));
                }
            }
            let literal = expr_to_literal(value).ok_or(PlanError::Unsupported(
                "a value compared with a column is not a literal",
            ))?;
            Ok(ColumnLiteral::Plain(literal_for_column(
                literal, column, cols,
            )?))
        }
        Print::Decimal { scale } => typed(exact_number(value), scale, "a DECIMAL takes a number"),
        Print::Date => {
            const EXPECTED: &str = "a DATE takes 'YYYY-MM-DD'";
            if let Some(time) = fold::local(value) {
                return Ok(ColumnLiteral::Scaled(time.days()));
            }
            let days = match date {
                Some(days) => Some(days),
                None => days_from_text(text(EXPECTED)?.as_bytes()),
            };
            typed(days.map(Exact::integer), 0, EXPECTED)
        }
        Print::Time { unit, .. } => {
            const EXPECTED: &str = "a TIME takes 'HH:MM:SS' and any fraction of a second";
            let time = time_of_day(text(EXPECTED)?).map(|time| time.read_in(unit));
            typed(time, unit.digits(), EXPECTED)
        }
        Print::Timestamp { unit, utc } => {
            const EXPECTED: &str =
                "a TIMESTAMP takes 'YYYY-MM-DD HH:MM:SS', any fraction of a second, and an offset from UTC only if adjusted to UTC";
            let naive =
                date.is_some() || (moved(value).is_some() && fold::time(value, false).is_some());
            let written = match utc {
                true => fold::time(value, true),
                false => fold::local(value),
            };
            let time = match (date, written) {
                (_, None) | (Some(_), _) if utc && naive => {
                    return Err(PlanError::Unsupported(TYPED))
                }
                (Some(days), _) => Some(Exact::integer(days * 86_400)),
                (None, Some(time)) => Some(time),
                (None, None) => timestamp(text(EXPECTED)?, utc).map(|time| time.read_in(unit)),
            };
            typed(time, unit.digits(), EXPECTED)
        }
        Print::Uuid => Err(PlanError::Unsupported(
            "a UUID column compared with a literal",
        )),
    }
}

/// `value` as column `column` compares with it. A `'YYYY-MM-DD'` literal against a numeric
/// column means days since 1970-01-01, the storage of Parquet `DATE` (and ClickBench
/// `EventDate`). `'NaN'` and `'inf'` pass through for float columns. Any other text against a
/// number, and any number against text, is refused: DuckDB casts one to the other's type, or
/// refuses, and the executor compares neither.
fn literal_for_column(
    value: Literal,
    column: u32,
    cols: &Columns<'_, '_>,
) -> Result<Literal, PlanError> {
    match (&value, cols.kind(column)) {
        (Literal::Text(text), Some(ColumnKind::Number)) => {
            if float_text_literal(text).is_some() && cols.ty(column) == Some(Type::Float) {
                return Ok(value);
            }
            days_from_text(text.as_bytes())
                .map(Literal::Int)
                .ok_or(PlanError::TextForNumber)
        }
        (Literal::Int(_) | Literal::Float(_), Some(ColumnKind::Text)) => {
            Err(PlanError::NumberForText)
        }
        _ => Ok(value),
    }
}
