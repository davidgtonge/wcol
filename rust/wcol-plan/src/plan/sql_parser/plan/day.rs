//! The day a time is in, DuckDB's cast to a DATE, and the names of a date's fields.

use super::{fold, interval, Columns, Interval, PlanError, TYPED};
use crate::plan::sql_parser::{CastKind, Expr};
use wcol_data::catalog::TimeUnit;
use wcol_exec::kernels::compute::Format;
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::program::result_columns::Print;

pub(super) const FIELD: PlanError = PlanError::Unsupported(
    "a date field but year, quarter, month, week, day, a day's number, hour, minute, second, \
     millisecond and epoch",
);

/// The refusal of a DATE and a number that DuckDB does not add to one.
pub(super) const DAYS: &str =
    "a DATE and a number of days that is not an INTEGER, as in DuckDB: write CAST(n AS INTEGER)";

/// Whether `left op right` may be of DATEs. DuckDB reads a text, or another type's NULL, beside one
/// as something else: but the first of two DATEs may be a text.
pub(super) fn takes_dates(op: ArithOp, left: &Expr<'_>, right: &Expr<'_>) -> bool {
    let is_text = |expr: &Expr<'_>| matches!(expr, Expr::Str(_));
    let is_no_null = |expr: &Expr<'_>| match expr.written_null() {
        Some(of) => of == CastKind::Date,
        None => *expr != Expr::Null,
    };
    let texts = match op {
        ArithOp::Add => is_text(left) || is_text(right),
        ArithOp::Sub => is_text(right),
        _ => return false,
    };
    !texts && is_no_null(left) && is_no_null(right)
}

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
    /// `cast`, `CAST(time AS DATE)`: of what the query writes, the day it is ([`fold::date`]); of
    /// a DATE, itself; or of a local TIMESTAMP. An instant's day is a time zone's.
    pub(super) fn day(&mut self, cast: &Expr<'_>, time: &Expr<'_>) -> Result<u32, PlanError> {
        if let Some(days) = fold::date(cast) {
            return self.add_printed(ColumnExpr::Constant(Value::Int(days)), Some(Print::Date));
        }
        let column = self.resolve(time)?;
        match self.print(column) {
            Print::Date => Ok(column),
            _ if self.is_null(column) => self.null(CastKind::Date),
            Print::Timestamp { unit, utc: false } => self.add(ColumnExpr::Day { column, unit }),
            _ => Err(PlanError::Unsupported(
                "a cast to DATE but of 'YYYY-MM-DD', a DATE or a TIMESTAMP without a time zone",
            )),
        }
    }

    /// The constant column of the TIMESTAMP or TIMESTAMPTZ `expr` writes, moved by an INTERVAL or
    /// not, if it is one: in microseconds, as DuckDB holds it.
    pub(super) fn time_literal(&mut self, expr: &Expr<'_>) -> Result<Option<u32>, PlanError> {
        let written = |&utc: &bool| Some((fold::time(expr, utc)?.micros()?, utc));
        let Some((micros, utc)) = [false, true].iter().find_map(written) else {
            return Ok(None);
        };
        let unit = TimeUnit::Micros;
        self.add_printed(
            ColumnExpr::Constant(Value::Int(micros)),
            Some(Print::Timestamp { unit, utc }),
        )
        .map(Some)
    }

    /// `CAST(time AS TIMESTAMP)`, or AS TIMESTAMPTZ if `utc`: of a DATE its midnight, or of a time
    /// that is one already. One with a time zone is another without by that zone.
    pub(super) fn timestamp(&mut self, time: &Expr<'_>, utc: bool) -> Result<u32, PlanError> {
        let column = self.resolve(time)?;
        match self.print(column) {
            Print::Date if !utc => self.in_unit(column, TimeUnit::Micros),
            Print::Timestamp { utc: own, unit } if own == utc && unit != TimeUnit::Nanos => {
                self.in_unit(column, TimeUnit::Micros)
            }
            _ => Err(PlanError::Unsupported(
                "a cast to TIMESTAMP but of 'YYYY-MM-DD HH:MM:SS', a DATE or a TIMESTAMP",
            )),
        }
    }

    /// The type a text beside column `id` is cast to, where that is a DATE or a TIMESTAMP.
    pub(super) fn time_type(&self, id: u32) -> Option<&'static str> {
        match self.print(id) {
            Print::Date => Some("date"),
            Print::Timestamp { utc: false, .. } => Some("timestamp"),
            Print::Timestamp { utc: true, .. } => Some("timestamptz"),
            _ => None,
        }
    }

    /// Make `ids` TIMESTAMPs of one unit, the finest of theirs, where they are of several, or
    /// DATEs among them, as DuckDB casts them: a DATE is a whole number of any. A DATE or a local
    /// TIMESTAMP beside an instant is one of UTC where the query writes that instant; beside a
    /// column's it is left, as it is one of a time zone.
    pub(super) fn in_one_unit(&mut self, ids: &mut [u32]) -> Result<(), PlanError> {
        let prints: Vec<_> = ids.iter().map(|&id| self.print(id)).collect();
        let local =
            |print: &Print| matches!(print, Print::Date | Print::Timestamp { utc: false, .. });
        let instant = |print: &Print| matches!(print, Print::Timestamp { utc: true, .. });
        let same = prints.iter().all(|print| *print == prints[0]);
        let written = |(id, print): (&u32, &Print)| match self.expr(*id) {
            Some(ColumnExpr::Constant(_)) => instant(print),
            _ => local(print),
        };
        let in_utc = prints.iter().any(instant) && ids.iter().zip(&prints).all(written);
        if same || !(in_utc || prints.iter().all(local) || prints.iter().all(instant)) {
            return Ok(());
        }
        let units = prints.iter().filter_map(|print| match print {
            Print::Timestamp { unit, .. } => Some(*unit),
            _ => None,
        });
        if let Some(unit) = units.max_by_key(|unit| unit.digits()) {
            for id in ids {
                *id = self.in_unit(*id, unit)?;
                if in_utc {
                    *id = self.at_utc(*id, unit)?;
                }
            }
        }
        Ok(())
    }

    /// TIMESTAMP column `id`, which counts `unit`, as the instant it is in UTC.
    fn at_utc(&mut self, id: u32, unit: TimeUnit) -> Result<u32, PlanError> {
        let print = Print::Timestamp { unit, utc: true };
        if self.print(id) == print {
            return Ok(id);
        }
        let same = ColumnExpr::AddInterval {
            column: id,
            ticks: Ticks::Of(unit),
            unit,
            months: 0,
            add: 0,
        };
        self.add_printed(same, Some(print))
    }

    /// DATE or TIMESTAMP column `id` as a TIMESTAMP that counts `unit`, no coarser than its own.
    pub(super) fn in_unit(&mut self, id: u32, unit: TimeUnit) -> Result<u32, PlanError> {
        let ticks = match self.print(id) {
            Print::Timestamp { unit: own, .. } if own == unit => return Ok(id),
            Print::Timestamp { unit, .. } => Ticks::Of(unit),
            Print::Date => Ticks::Days,
            _ => return Err(PlanError::Unsupported(TYPED)),
        };
        self.add(ColumnExpr::AddInterval {
            column: id,
            ticks,
            unit,
            months: 0,
            add: 0,
        })
    }

    /// `time` moved `by`, DuckDB's `+` of a DATE or TIMESTAMP and an INTERVAL: a TIMESTAMP in
    /// microseconds, or in nanoseconds of one in them.
    pub(super) fn later(&mut self, time: &Expr<'_>, by: Interval) -> Result<u32, PlanError> {
        const ZONED: PlanError = PlanError::Unsupported(
            "days or more added to a TIMESTAMP with a time zone, in which their lengths are",
        );
        if let Some(CastKind::Timestamp { utc: true }) = time.written_null() {
            return self.null(CastKind::Timestamp { utc: true });
        }
        let calendar = by.months != 0 || by.days != 0;
        let column = self.resolve(time)?;
        let (ticks, utc) = match self.print(column) {
            Print::Date => (Ticks::Days, false),
            Print::Timestamp { unit, utc } => (Ticks::Of(unit), utc),
            _ if self.is_null(column) => return self.null(CastKind::Timestamp { utc: false }),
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
    /// an integer of seconds ([`Self::counts_seconds`]). A DATE's is a TIMESTAMP in microseconds.
    pub(super) fn date_trunc(&mut self, field: &str, time: &Expr<'_>) -> Result<u32, PlanError> {
        let field = self::field(&field.to_ascii_lowercase()).ok_or(FIELD)?;
        let column = self.resolve(time)?;
        if self.is_null(column) {
            return Ok(column);
        }
        let ticks = match field == DateField::Minute && self.counts_seconds(column) {
            true => Ticks::Of(TimeUnit::Seconds),
            false => self.ticks(column)?,
        };
        let start = self.add(ColumnExpr::DateTrunc {
            column,
            field,
            ticks,
        })?;
        match ticks {
            Ticks::Days => self.in_unit(start, TimeUnit::Micros),
            Ticks::Of(_) => Ok(start),
        }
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
            // Of a NULL without a type, a field is NULL in any.
            _ if self.is_null(column) && self.ty(column) == Some(Type::Int) => Ok(Ticks::Days),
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

    /// `left op right` where either is a DATE: the days from one to another, or a DATE so many days
    /// on or back. `None` where neither is.
    pub(super) fn of_dates(
        &mut self,
        op: ArithOp,
        left: u32,
        right: u32,
    ) -> Result<Option<u32>, PlanError> {
        let (column, days) = match (op, [left, right].map(|id| self.print(id) == Print::Date)) {
            (_, [false, false]) => return Ok(None),
            (ArithOp::Sub, [true, true]) => return self.days(left, right).map(Some),
            (ArithOp::Add, [true, false]) => (left, right),
            (ArithOp::Add, [false, true]) => (right, left),
            (ArithOp::Sub, [true, false]) => (left, right),
            _ => return Err(PlanError::Unsupported(TYPED)),
        };
        if !self.is_integer(days) {
            return Err(PlanError::Unsupported(DAYS));
        }
        let days = match op {
            ArithOp::Sub => self.negated(days)?,
            _ => days,
        };
        self.add(ColumnExpr::AddDays { column, days }).map(Some)
    }

    /// DATE `left` less DATE `right`, in days: of 64 bits, as two infinite ones are further apart
    /// than 32 hold.
    fn days(&mut self, left: u32, right: u32) -> Result<u32, PlanError> {
        let to = CastTo::Int64;
        let left = self.add(ColumnExpr::Cast { column: left, to })?;
        self.add(ColumnExpr::Arith {
            op: ArithOp::Sub,
            left,
            right,
            of: Type::Int,
        })
    }

    /// Integer `id` of 32 bits, less than none where it is more.
    fn negated(&mut self, id: u32) -> Result<u32, PlanError> {
        if let Some(value) = self.constant(id) {
            return self.add(ColumnExpr::Constant(Value::Int(-value)));
        }
        let left = self.add(ColumnExpr::Constant(Value::Int(0)))?;
        self.add(ColumnExpr::Arith {
            op: ArithOp::Sub,
            left,
            right: id,
            of: Type::Int,
        })
    }

    /// Whether DuckDB has column `id` as an INTEGER or a narrower type.
    pub(super) fn is_integer(&self, id: u32) -> bool {
        self.print(id) == Print::Plain
            && match self.expr(id) {
                Some(&ColumnExpr::Cast { to, .. }) => {
                    matches!(to, CastTo::Int32 | CastTo::TryInt32)
                }
                Some(&ColumnExpr::Arith {
                    left,
                    right,
                    of: Type::Int,
                    ..
                }) => self.is_integer(left) && self.is_integer(right),
                Some(ColumnExpr::Case {
                    branches,
                    otherwise,
                    of: Type::Int,
                }) => (branches.iter().map(|branch| branch.then))
                    .chain(*otherwise)
                    .all(|value| self.is_integer(value)),
                _ => self.narrow(id),
            }
    }
}
