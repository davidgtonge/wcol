//! A column's values in Python. What they are follows from its Arrow type (`docs/arrow.md`), and
//! never from the values.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, DecimalType, Float32Type, Float64Type, Int32Type, Int64Type,
};
use arrow_array::Array;
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use pyo3::prelude::*;
use pyo3::types::PyList;

use wcol_data::error::{ErrorClass, WcolError as Why};

use crate::failure::Failure;

/// The values of `column`, called `name`, with `None` for NULL. A value that Python's type has no
/// place for is refused, not rounded.
pub fn values<'py>(
    py: Python<'py>,
    name: &str,
    column: &dyn Array,
) -> PyResult<Bound<'py, PyList>> {
    let class = |module: &str, name: &str| py.import(module)?.getattr(name);
    let or_refused = |value: Option<Bound<'py, PyAny>>, to: &str| {
        let why = || {
            format!(
                "column {name}: Python's {to} cannot hold one of its values. Read this answer as \
                 Arrow, which can."
            )
        };
        value.ok_or_else(|| Failure::Query(Why::new(ErrorClass::Refused, why())).into())
    };
    match column.data_type() {
        DataType::Boolean => PyList::new(py, column.as_boolean()),
        DataType::Int32 => PyList::new(py, column.as_primitive::<Int32Type>()),
        DataType::Int64 => PyList::new(py, column.as_primitive::<Int64Type>()),
        DataType::Float32 => PyList::new(py, column.as_primitive::<Float32Type>()),
        DataType::Float64 => PyList::new(py, column.as_primitive::<Float64Type>()),
        DataType::Utf8 => PyList::new(py, column.as_string::<i32>()),
        DataType::Binary => PyList::new(py, column.as_binary::<i32>()),
        // A sum of integers, or a decimal that has no digits after its point.
        DataType::Decimal128(_, 0) => PyList::new(py, column.as_primitive::<Decimal128Type>()),
        DataType::Decimal128(precision, scale) => {
            let decimal = class("decimal", "Decimal")?;
            let digits = |units| Decimal128Type::format_decimal(units, *precision, *scale);
            let units = column.as_primitive::<Decimal128Type>().iter();
            list(py, units, |units| decimal.call1((digits(units),)))
        }
        DataType::FixedSizeBinary(16) => {
            let uuid = class("uuid", "UUID")?;
            let bytes = column.as_fixed_size_binary().iter();
            list(py, bytes, |bytes| uuid.call1((py.None(), bytes)))
        }
        DataType::Date32 => list(py, integers(column), |days| {
            let date = date(days).and_then(|date| date.into_pyobject(py).ok());
            or_refused(date.map(Bound::into_any), "datetime.date")
        }),
        DataType::Time32(unit) | DataType::Time64(unit) => list(py, integers(column), |units| {
            let time = micros(units, *unit).and_then(time);
            let time = time.and_then(|time| time.into_pyobject(py).ok());
            or_refused(time.map(Bound::into_any), "datetime.time")
        }),
        DataType::Timestamp(unit, zone) => list(py, integers(column), |units| {
            let at = micros(units, *unit).and_then(DateTime::<Utc>::from_timestamp_micros);
            let at = at.and_then(|at| match zone {
                Some(_) => at.into_pyobject(py).ok(),
                None => at.naive_utc().into_pyobject(py).ok(),
            });
            or_refused(at.map(Bound::into_any), "datetime.datetime")
        }),
        other => {
            let why = format!("column {name}: no answer has {other}");
            Err(Failure::Query(why.into()).into())
        }
    }
}

/// `values`, each as `to` has it in Python.
fn list<'py, T>(
    py: Python<'py>,
    values: impl Iterator<Item = Option<T>>,
    to: impl Fn(T) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyList>> {
    let values = values.map(|value| value.map(&to).transpose());
    PyList::new(py, values.collect::<PyResult<Vec<_>>>()?)
}

/// The integers in which `column` counts days or a unit of time.
fn integers(column: &dyn Array) -> impl Iterator<Item = Option<i64>> {
    let data = column.to_data();
    let wide = matches!(
        data.data_type(),
        DataType::Time64(_) | DataType::Timestamp(..)
    );
    (0..data.len()).map(move |row| {
        let value = || match wide {
            true => data.buffer::<i64>(0)[row],
            false => data.buffer::<i32>(0)[row].into(),
        };
        data.is_valid(row).then(value)
    })
}

/// `units` as Python counts time: `None` for nanoseconds that are no whole number of them, or if
/// they are too many.
fn micros(units: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => units.checked_mul(1_000_000),
        TimeUnit::Millisecond => units.checked_mul(1_000),
        TimeUnit::Microsecond => Some(units),
        TimeUnit::Nanosecond => (units % 1_000 == 0).then_some(units / 1_000),
    }
}

/// `days` after 1970-01-01.
fn date(days: i64) -> Option<NaiveDate> {
    Some(DateTime::<Utc>::from_timestamp(days.checked_mul(86_400)?, 0)?.date_naive())
}

/// `micros` after midnight: `None` for 24:00.
fn time(micros: i64) -> Option<NaiveTime> {
    let (seconds, rest) = (micros / 1_000_000, micros % 1_000_000);
    let nanos = u32::try_from(rest * 1_000).ok()?;
    NaiveTime::from_num_seconds_from_midnight_opt(u32::try_from(seconds).ok()?, nanos)
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        Date32Array, Time32MillisecondArray, Time64NanosecondArray, TimestampSecondArray,
    };

    use super::*;

    #[test]
    fn days_and_units_of_time_are_integers_of_either_width_and_none_for_null() {
        let days = Date32Array::from(vec![Some(393), None, Some(-1)]);
        assert_eq!(
            integers(&days).collect::<Vec<_>>(),
            [Some(393), None, Some(-1)]
        );
        let narrow = Time32MillisecondArray::from(vec![Some(i32::MAX), None]);
        let narrow: Vec<_> = integers(&narrow).collect();
        assert_eq!(narrow, [Some(i32::MAX.into()), None]);
        let wide = Time64NanosecondArray::from(vec![None, Some(86_399_999_999_999)]);
        let wide: Vec<_> = integers(&wide).collect();
        assert_eq!(wide, [None, Some(86_399_999_999_999)]);
        let stamps = TimestampSecondArray::from(vec![Some(i64::MIN), Some(1_373_832_000)]);
        let stamps: Vec<_> = integers(&stamps).collect();
        assert_eq!(stamps, [Some(i64::MIN), Some(1_373_832_000)]);
    }

    #[test]
    fn python_counts_time_in_microseconds() {
        assert_eq!(
            micros(981_176_706, TimeUnit::Second),
            Some(981_176_706_000_000)
        );
        assert_eq!(
            micros(981_176_706_003, TimeUnit::Millisecond),
            Some(981_176_706_003_000)
        );
        assert_eq!(micros(-7, TimeUnit::Microsecond), Some(-7));
        assert_eq!(
            micros(2_017_013_001_000, TimeUnit::Nanosecond),
            Some(2_017_013_001)
        );
        assert_eq!(micros(-5_000, TimeUnit::Nanosecond), Some(-5));
    }

    #[test]
    fn a_time_python_has_no_place_for_is_none_and_not_rounded() {
        // A part of a microsecond.
        assert_eq!(micros(2_017_013_001_001, TimeUnit::Nanosecond), None);
        assert_eq!(micros(-1, TimeUnit::Nanosecond), None);
        // More microseconds than 64 bits count.
        assert_eq!(micros(i64::MAX / 1_000_000 + 1, TimeUnit::Second), None);
        assert_eq!(micros(i64::MIN / 1_000 - 1, TimeUnit::Millisecond), None);
        assert_eq!(micros(i64::MAX, TimeUnit::Microsecond), Some(i64::MAX));
    }

    #[test]
    fn a_date_is_so_many_days_after_1970() {
        assert_eq!(date(0), NaiveDate::from_ymd_opt(1970, 1, 1));
        assert_eq!(date(393), NaiveDate::from_ymd_opt(1971, 1, 29));
        assert_eq!(date(-1), NaiveDate::from_ymd_opt(1969, 12, 31));
        assert_eq!(date(15_901), NaiveDate::from_ymd_opt(2013, 7, 15));
        assert_eq!(date(i64::MAX), None);
        assert_eq!(date(i64::from(i32::MAX)), None);
    }

    #[test]
    fn a_time_is_within_the_day() {
        let of = |hour, minute, second, micro| {
            NaiveTime::from_hms_micro_opt(hour, minute, second, micro)
        };
        assert_eq!(time(0), of(0, 0, 0, 0));
        assert_eq!(time(2_017_013_001), of(0, 33, 37, 13_001));
        assert_eq!(time(86_399_999_999), of(23, 59, 59, 999_999));
        // 24:00, which Python's time has not, and what is outside the day.
        assert_eq!(time(86_400_000_000), None);
        assert_eq!(time(-1), None);
        assert_eq!(time(-3_600_000_000), None);
        assert_eq!(time(i64::MAX), None);
    }
}
