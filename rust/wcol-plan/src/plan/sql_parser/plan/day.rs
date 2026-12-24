//! The day a time is in, DuckDB's cast to a DATE, and the names of a date's fields.

use super::{fold, Columns, PlanError};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::TimeUnit;
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::program::result_columns::Print;

/// The field DuckDB's date functions name `name`, in lower case.
pub(super) fn field(name: &str) -> Option<DateField> {
    Some(match name {
        "year" => DateField::Year,
        "quarter" => DateField::Quarter,
        "month" => DateField::Month,
        "week" | "weekofyear" => DateField::Week,
        "day" | "dayofmonth" => DateField::Day,
        "dow" | "dayofweek" | "weekday" => DateField::DayOfWeek,
        "isodow" => DateField::IsoDayOfWeek,
        "doy" | "dayofyear" => DateField::DayOfYear,
        "hour" => DateField::Hour,
        "minute" => DateField::Minute,
        "second" => DateField::Second,
        _ => return None,
    })
}

impl Columns<'_, '_> {
    /// `cast`, `CAST(time AS DATE)`: of a text the query writes, the day it is; of a DATE,
    /// itself; or of a local TIMESTAMP. An instant's day is a time zone's.
    pub(super) fn day(&mut self, cast: &Expr<'_>, time: &Expr<'_>) -> Result<u32, PlanError> {
        if let Some(days) = fold::date(cast) {
            let column = self.add(ColumnExpr::Constant(Value::Int(days * 86_400)))?;
            let to = CastTo::Date(TimeUnit::Seconds);
            return self.add(ColumnExpr::Cast { column, to });
        }
        let column = self.resolve(time)?;
        match self.print(column) {
            Print::Date => Ok(column),
            Print::Timestamp { unit, utc: false } => self.add(ColumnExpr::Cast {
                column,
                to: CastTo::Date(unit),
            }),
            _ => Err(PlanError::Unsupported(
                "a cast to DATE but of 'YYYY-MM-DD', a DATE or a TIMESTAMP without a time zone",
            )),
        }
    }

    /// DuckDB's `EXTRACT(field FROM value)`, or its `DATE_TRUNC('field', value)` (`trunc`), of
    /// a DATE or TIMESTAMP; or the minute of an integer of seconds since the epoch, UTC, as
    /// ClickBench's `toDateTime` reads one.
    pub(super) fn date(
        &mut self,
        field: &str,
        value: &Expr<'_>,
        trunc: bool,
    ) -> Result<ColumnExpr, PlanError> {
        let field = field.to_ascii_lowercase();
        if field == "epoch" && !trunc {
            return self.epoch(value);
        }
        let field = self::field(&field).ok_or(PlanError::Unsupported(
            "a date field but year, quarter, month, week, day, a day's number, hour, minute, \
             second and epoch",
        ))?;
        let column = self.resolve(value)?;
        let ticks = match self.print(column) {
            Print::Date => Ticks::Days,
            Print::Timestamp { unit, .. } => Ticks::Of(unit),
            Print::Plain if field == DateField::Minute && self.ty(column) == Some(Type::Int) => {
                return Ok(match trunc {
                    true => ColumnExpr::TruncMinute { seconds: column },
                    false => ColumnExpr::MinuteOfHour { seconds: column },
                });
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "a date field of other than a date or time",
                ))
            }
        };
        Ok(match trunc {
            true => ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            },
            false => ColumnExpr::DatePart {
                column,
                field,
                ticks,
            },
        })
    }

    /// The seconds from 1970-01-01 to the DATE or TIMESTAMP `time`, a DOUBLE.
    fn epoch(&mut self, time: &Expr<'_>) -> Result<ColumnExpr, PlanError> {
        let left = self.resolve(time)?;
        let (op, by) = match self.print(left) {
            Print::Date => (ArithOp::Mul, 86_400.0),
            Print::Timestamp { unit, .. } => (ArithOp::Div, 10f64.powi(i32::from(unit.digits()))),
            _ => {
                return Err(PlanError::Unsupported(
                    "a date field of other than a date or time",
                ))
            }
        };
        let right = self.add(ColumnExpr::Constant(Value::Float(by.to_bits())))?;
        Ok(ColumnExpr::Arith {
            op,
            left,
            right,
            of: Type::Float,
        })
    }
}
