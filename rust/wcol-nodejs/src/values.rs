//! An answer's columns as `nodejs/index.js` reads them. What a column's values are there follows
//! from its type ([`ResultType`]) and the form asked for, and never from the values.

use serde::Deserialize;
use serde_json::json;
use wcol::query::Column;
use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, FloatVec, IntVec, OwnedColumn};
use wcol_exec::tasks::finalise::json::{write_value, Print};
use wcol_plan::plan::ResultType;

use crate::napi::Js;

/// The form of an answer in JavaScript.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Form {
    /// Objects, where a type that JavaScript has no value for is text.
    Rows,
    /// Typed arrays, where it is the integers it counts.
    Columns,
}

/// `columns` as JSON: each one's `name`, `type` and what goes with it, as `Column` of
/// `nodejs/index.d.ts` has them.
pub fn describe(columns: &[Column]) -> String {
    let unit = |unit| match unit {
        TimeUnit::Seconds => "s",
        TimeUnit::Millis => "ms",
        TimeUnit::Micros => "us",
        TimeUnit::Nanos => "ns",
    };
    let describe = |column: &Column| {
        let mut described = match column.ty {
            ResultType::Boolean => json!({"type": "boolean"}),
            ResultType::Int32 => json!({"type": "int32"}),
            ResultType::Int53 => json!({"type": "int53"}),
            ResultType::Int64 | ResultType::IntegerSum => json!({"type": "int64"}),
            ResultType::Float32 | ResultType::Float64 | ResultType::ScaledFloat { .. } => {
                json!({"type": "double"})
            }
            ResultType::Decimal { scale, .. } => json!({"type": "decimal", "scale": scale}),
            ResultType::Text | ResultType::Bytes => json!({"type": "text"}),
            ResultType::Uuid => json!({"type": "uuid"}),
            ResultType::Date => json!({"type": "date"}),
            ResultType::Time { unit: of, utc } => {
                json!({"type": "time", "unit": unit(of), "utc": utc})
            }
            ResultType::Timestamp { unit: of, utc } => {
                json!({"type": "timestamp", "unit": unit(of), "utc": utc})
            }
        };
        described["name"] = json!(column.name);
        described
    };
    let columns: Vec<_> = columns.iter().map(describe).collect();
    json!(columns).to_string()
}

/// A column's values, all of a batch's rows, as three arguments: a byte a row that is 0 where the
/// row is NULL; the values, as an array of numbers or as one text; and of a text, where each
/// row's part begins and the last one ends, in UTF-16 units.
pub fn column(column: OwnedColumn, ty: ResultType, form: Form) -> WcolResult<[Js; 3]> {
    match (print(ty), form) {
        (Some(print), Form::Rows) | (Some(print @ Print::Uuid), Form::Columns) => {
            return printed(column, print)
        }
        _ => {}
    }
    match column {
        OwnedColumn::I64 { values, nulls, .. } => integers(values, nulls, ty),
        OwnedColumn::F64 { values, nulls, .. } => {
            let values = doubles(values, ty)?;
            Ok([Js::from(nulls), Js::from(values), Js::Undefined])
        }
        OwnedColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => match (ty, form) {
            (ResultType::Text | ResultType::Bytes, _) | (ResultType::IntegerSum, Form::Rows) => {
                Ok(text(offsets, bytes, nulls))
            }
            (ResultType::IntegerSum | ResultType::Decimal { .. }, _) => Err(WcolError::new(
                ErrorClass::Refused,
                "a sum is past 64 bits: read this answer's rows, or CAST what it adds to DOUBLE",
            )),
            _ => Err(format!("text in a column of {ty:?}").into()),
        },
        OwnedColumn::DictId { .. } => Err("a dictionary's ids".into()),
    }
}

/// How a value that is text in rows prints.
fn print(ty: ResultType) -> Option<Print> {
    Some(match ty {
        ResultType::Decimal { scale, .. } => Print::Decimal { scale },
        ResultType::Uuid => Print::Uuid,
        ResultType::Date => Print::Date,
        ResultType::Time { unit, utc } => Print::Time { unit, utc },
        ResultType::Timestamp { unit, utc } => Print::Timestamp { unit, utc },
        _ => return None,
    })
}

/// Integers as `ty` has them in JavaScript, 64-bit ones in the vector they came in. A type of
/// other values comes as integers only where every row is NULL.
fn integers(values: IntVec, nulls: Vec<u8>, ty: ResultType) -> WcolResult<[Js; 3]> {
    let view = values.view();
    let fits = |least: i64, most: i64| {
        let mut held = nulls.iter().zip(view.iter());
        match held.all(|(valid, value)| *valid == 0 || (least..=most).contains(&value)) {
            true => Ok(()),
            false => Err(WcolError::from(format!("a value that is not of {ty:?}"))),
        }
    };
    let values = match ty {
        ResultType::Boolean => {
            fits(0, 1)?;
            Js::from(view.iter().map(|value| value as u8).collect::<Vec<_>>())
        }
        ResultType::Int32 | ResultType::Date => {
            fits(i32::MIN.into(), i32::MAX.into())?;
            match values {
                IntVec::I32(values) => Js::from(values),
                _ => Js::from(view.iter().map(|value| value as i32).collect::<Vec<_>>()),
            }
        }
        ResultType::Int53 => {
            fits(-(1 << 53), 1 << 53)?;
            Js::from(view.iter().map(|value| value as f64).collect::<Vec<_>>())
        }
        ResultType::Int64
        | ResultType::IntegerSum
        | ResultType::Decimal { .. }
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => match values {
            IntVec::I64(values) => Js::from(values),
            _ => Js::from(view.iter().collect::<Vec<_>>()),
        },
        ResultType::Float32 | ResultType::Float64 | ResultType::ScaledFloat { .. } => {
            fits(1, 0)?;
            Js::from(vec![0f64; nulls.len()])
        }
        ResultType::Text | ResultType::Bytes | ResultType::Uuid => {
            fits(1, 0)?;
            return Ok(text(vec![0; nulls.len() + 1], Vec::new(), nulls));
        }
    };
    Ok([Js::from(nulls), values, Js::Undefined])
}

fn doubles(values: FloatVec, ty: ResultType) -> WcolResult<Vec<f64>> {
    let mut values = match values {
        FloatVec::F64(values) => values,
        FloatVec::F32(values) => values.into_iter().map(f64::from).collect(),
    };
    match ty {
        ResultType::Float32 | ResultType::Float64 => {}
        ResultType::ScaledFloat { scale } => {
            let units = 10f64.powi(i32::from(scale));
            values.iter_mut().for_each(|value| *value /= units);
        }
        _ => return Err(format!("floats in a column of {ty:?}").into()),
    }
    Ok(values)
}

/// The values of `bytes` between each two of `offsets` as one text. A value that is not UTF-8
/// reads as it does in the JSON.
fn text(offsets: Vec<u32>, bytes: Vec<u8>, nulls: Vec<u8>) -> [Js; 3] {
    let (text, offsets) = match String::from_utf8(bytes) {
        // A byte is a UTF-16 unit.
        Ok(text) if text.is_ascii() => (text, offsets),
        Ok(text) => utf16(text.as_bytes(), &offsets),
        Err(err) => utf16(err.as_bytes(), &offsets),
    };
    [Js::from(nulls), Js::Text(text), Js::from(offsets)]
}

/// The values of `bytes` between each two of `offsets`, and where they lie in UTF-16 units.
fn utf16(bytes: &[u8], offsets: &[u32]) -> (String, Vec<u32>) {
    let (mut text, mut units) = (String::with_capacity(bytes.len()), 0);
    let mut ends = Vec::with_capacity(offsets.len());
    ends.push(0);
    for span in offsets.windows(2) {
        let value = String::from_utf8_lossy(&bytes[span[0] as usize..span[1] as usize]);
        units += value.chars().map(char::len_utf16).sum::<usize>() as u32;
        ends.push(units);
        text.push_str(&value);
    }
    (text, ends)
}

/// `column`'s values as the JSON prints them.
fn printed(column: OwnedColumn, print: Print) -> WcolResult<[Js; 3]> {
    let (mut text, mut ends, mut value) = (String::new(), vec![0], String::new());
    let mut row = |entry: Option<Entry<'_>>| {
        if let Some(entry) = entry {
            value.clear();
            write_value(&mut value, entry, print)?;
            text.push_str(value.trim_matches('"'));
        }
        ends.push(text.len() as u32);
        Ok::<_, WcolError>(())
    };
    let nulls = match column {
        OwnedColumn::I64 { values, nulls, .. } => {
            for (value, valid) in values.view().iter().zip(&nulls) {
                row((*valid != 0).then_some(Entry::Int(value)))?;
            }
            nulls
        }
        OwnedColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => {
            for (span, valid) in offsets.windows(2).zip(&nulls) {
                let value = &bytes[span[0] as usize..span[1] as usize];
                row((*valid != 0).then_some(Entry::Bytes(value)))?;
            }
            nulls
        }
        OwnedColumn::F64 { .. } | OwnedColumn::DictId { .. } => {
            return Err(format!("floats or ids where {print:?} is").into())
        }
    };
    Ok([Js::from(nulls), Js::Text(text), Js::from(ends)])
}
