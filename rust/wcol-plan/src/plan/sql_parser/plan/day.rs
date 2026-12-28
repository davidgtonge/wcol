//! The day a time is in, DuckDB's cast to a DATE, and the names of a date's fields.

use super::{fold, interval, Columns, Interval, PlanError};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::TimeUnit;
use wcol_exec::kernels::compute::Format;
use wcol_exec::program::compute::{ArithOp, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::program::result_columns::Print;

pub(super) const FIELD: PlanError = PlanError::Unsupported(
    "a date field but year, quarter, month, week, day, a day's number, hour, minute, second, \
     millisecond and epoch",
);

/// The field DuckDB's date functions name `name`, in lower case.
pub(in crate::plan::sql_parser) fn field(name: &str) -> Option<DateField> {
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
        "millisecond" => DateField::Millisecond,
        _ => return None,
    })
}

impl Columns<'_, '_> {
    /// `cast`, `CAST(time AS DATE)`: of a text the query writes, the day it is; of a DATE,
    /// itself; or of a local TIMESTAMP. An instant's day is a time zone's.
    pub(super) fn day(&mut self, cast: &Expr<'_>, time: &Expr<'_>) -> Result<u32, PlanError> {
        if let Some(days) = fold::date(cast) {
            let column = self.add(ColumnExpr::Constant(Value::Int(days * 86_400)))?;
            let unit = TimeUnit::Seconds;
            return self.add(ColumnExpr::Day { column, unit });
        }
        let column = self.resolve(time)?;
        match self.print(column) {
            Print::Date => Ok(column),
            _ if self.is_null(column) => Ok(column),
            Print::Timestamp { unit, utc: false } => self.add(ColumnExpr::Day { column, unit }),
            _ => Err(PlanError::Unsupported(
                "a cast to DATE but of 'YYYY-MM-DD', a DATE or a TIMESTAMP without a time zone",
            )),
        }
    }

    /// `time` moved `by`, DuckDB's `+` of a DATE or TIMESTAMP and an INTERVAL: a TIMESTAMP in
    /// microseconds, or in nanoseconds of one in them.
    pub(super) fn later(&mut self, time: &Expr<'_>, by: Interval) -> Result<u32, PlanError> {
        const ZONED: PlanError = PlanError::Unsupported(
            "days or more added to a TIMESTAMP with a time zone, in which their lengths are",
        );
        let calendar = by.months != 0 || by.days != 0;
        // A TIMESTAMP or TIMESTAMPTZ literal is no column, so it is refused before it would be
        // resolved.
        if calendar && fold::time(time, true).is_some() {
            return Err(ZONED);
        }
        let literal = [false, true]
            .iter()
            .any(|&utc| fold::time(time, utc).is_some());
        if literal && interval::moved(time).is_none() {
            return Err(PlanError::Unsupported(
                "a TIMESTAMP literal in a column of the answer, moved by an INTERVAL or not",
            ));
        }
        let column = self.resolve(time)?;
        let (ticks, utc) = match self.print(column) {
            Print::Date => (Ticks::Days, false),
            Print::Timestamp { unit, utc } => (Ticks::Of(unit), utc),
            _ if self.is_null(column) => return Ok(column),
            _ => return Err(interval::ALONE),
        };
        if utc && calendar {
            return Err(ZONED);
        }
        let unit = match ticks {
            Ticks::Of(TimeUnit::Nanos) => TimeUnit::Nanos,
            _ => TimeUnit::Micros,
        };
        let per_micro = Ticks::Of(unit).per_day() / interval::DAY;
        let add = (by.fixed())
            .and_then(|micros| micros.checked_mul(per_micro))
            .ok_or(PlanError::Unsupported(
                "an INTERVAL past the range of a TIMESTAMP",
            ))?;
        self.add(ColumnExpr::AddInterval {
            column,
            ticks,
            unit,
            months: by.months,
            add,
        })
    }

    /// DuckDB's `EXTRACT(field FROM time)` of a DATE or TIMESTAMP, or the minute of an integer of
    /// seconds ([`Self::counts_seconds`]).
    pub(super) fn date_part(
        &mut self,
        field: DateField,
        time: &Expr<'_>,
    ) -> Result<ColumnExpr, PlanError> {
        let column = self.resolve(time)?;
        if field == DateField::Minute && self.counts_seconds(column) {
            return Ok(ColumnExpr::MinuteOfHour { seconds: column });
        }
        Ok(ColumnExpr::DatePart {
            column,
            field,
            ticks: self.ticks(column)?,
        })
    }

    /// DuckDB's `DATE_TRUNC('field', time)` of a DATE or TIMESTAMP, or the start of the minute of
    /// an integer of seconds ([`Self::counts_seconds`]).
    pub(super) fn date_trunc(
        &mut self,
        field: &str,
        time: &Expr<'_>,
    ) -> Result<ColumnExpr, PlanError> {
        let field = self::field(&field.to_ascii_lowercase()).ok_or(FIELD)?;
        let column = self.resolve(time)?;
        let ticks = match field == DateField::Minute && self.counts_seconds(column) {
            true => Ticks::Of(TimeUnit::Seconds),
            false => self.ticks(column)?,
        };
        Ok(ColumnExpr::DateTrunc {
            column,
            field,
            ticks,
        })
    }

    /// Whether `column` is a plain integer, whose minute is of the seconds it counts since the
    /// epoch, UTC, as ClickBench's `toDateTime` reads one.
    fn counts_seconds(&self, column: u32) -> bool {
        self.print(column) == Print::Plain && self.ty(column) == Some(Type::Int)
    }

    /// DuckDB's `DATE_SUB('field', from, to)`, of two DATEs or TIMESTAMPs.
    pub(super) fn date_sub(
        &mut self,
        field: &str,
        from: &Expr<'_>,
        to: &Expr<'_>,
    ) -> Result<ColumnExpr, PlanError> {
        let field = self::field(&field.to_ascii_lowercase()).ok_or(FIELD)?;
        let (from, to) = (self.resolve(from)?, self.resolve(to)?);
        Ok(ColumnExpr::DateSub {
            field,
            from,
            to,
            ticks: [self.ticks(from)?, self.ticks(to)?],
        })
    }

    /// What `column`, a DATE or TIMESTAMP, counts.
    fn ticks(&self, column: u32) -> Result<Ticks, PlanError> {
        match self.print(column) {
            Print::Date => Ok(Ticks::Days),
            Print::Timestamp { unit, .. } => Ok(Ticks::Of(unit)),
            // Of NULL, a field is NULL in any.
            _ if self.is_null(column) => Ok(Ticks::Days),
            _ => Err(PlanError::Unsupported(
                "a date field of other than a date or time",
            )),
        }
    }

    /// DuckDB's `STRFTIME(time, format)` of a DATE or TIMESTAMP, and a format that is one
    /// text for every row.
    pub(super) fn strftime(
        &mut self,
        time: &Expr<'_>,
        format: &Expr<'_>,
    ) -> Result<ColumnExpr, PlanError> {
        let format = self.constant_text(format).ok_or(PlanError::Unsupported(
            "STRFTIME of other than one format for every row",
        ))?;
        Format::new(&format).map_err(|why| {
            PlanError::UnsupportedFor("a STRFTIME format WCOL does not write", why.into())
        })?;
        let column = self.resolve(time)?;
        let ticks = match self.print(column) {
            Print::Date => Ticks::Days,
            // An instant's is written in UTC, as its fields are read.
            Print::Timestamp { unit, .. } => Ticks::Of(unit),
            _ if self.is_null(column) => Ticks::Days,
            _ => {
                return Err(PlanError::Unsupported(
                    "STRFTIME of other than a DATE or TIMESTAMP",
                ))
            }
        };
        Ok(ColumnExpr::Strftime {
            column,
            ticks,
            format,
        })
    }

    /// The seconds from 1970-01-01 to the DATE or TIMESTAMP `time`, a DOUBLE.
    pub(super) fn epoch(&mut self, time: &Expr<'_>) -> Result<ColumnExpr, PlanError> {
        let left = self.resolve(time)?;
        let (op, by) = match self.ticks(left)? {
            Ticks::Days => (ArithOp::Mul, 86_400.0),
            Ticks::Of(unit) => (ArithOp::Div, 10f64.powi(i32::from(unit.digits()))),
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
