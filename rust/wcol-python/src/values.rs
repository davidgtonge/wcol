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

use crate::failure::WcolError;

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
        value.ok_or_else(|| WcolError::with("WCOL_REFUSED", why()))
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
            Err(WcolError::with("WCOL_BUG", why))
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
