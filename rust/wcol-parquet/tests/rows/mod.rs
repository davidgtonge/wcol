//! Rows in the oracle's form: the scanner's outputs, and the values a synthetic chunk was
//! written from.

use crate::oracle::{Column as Rows, Values};
use crate::support::Value;
use wcol_data::Entries;
use wcol_data::WcolColumn;
use wcol_parquet::encoding::Physical;

pub fn is_bytes(physical: Physical) -> bool {
    matches!(
        physical,
        Physical::ByteArray | Physical::FixedLenByteArray(_)
    )
}

/// Append `more` to `rows`, a column in pieces.
pub fn extend(rows: &mut Rows, more: Rows) {
    rows.present.extend(more.present);
    match (&mut rows.values, more.values) {
        (Values::Int(a), Values::Int(b)) => a.extend(b),
        (Values::Float(a), Values::Float(b)) => a.extend(b),
        (
            Values::Bytes { offsets, bytes },
            Values::Bytes {
                offsets: o,
                bytes: b,
            },
        ) => {
            let base = bytes.len() as u32;
            offsets.extend(o[1..].iter().map(|end| base + end));
            bytes.extend(b);
        }
        _ => unreachable!("columns of one type"),
    }
}

/// An empty column in the oracle's form: integers widened to `i64`, floats to `f64`.
pub fn empty(physical: Physical) -> Rows {
    let values = match physical {
        Physical::Float | Physical::Double => Values::Float(Vec::new()),
        p if is_bytes(p) => Values::Bytes {
            offsets: vec![0],
            bytes: Vec::new(),
        },
        _ => Values::Int(Vec::new()),
    };
    Rows {
        name: String::new(),
        values,
        present: Vec::new(),
    }
}

/// Append a batch's rows of a column, dictionary ids resolved.
pub fn append(rows: &mut Rows, column: WcolColumn) {
    let present = column.present();
    rows.present.extend(present.iter().map(|&p| p != 0));
    match (column, &mut rows.values) {
        (WcolColumn::I64 { values, .. }, Values::Int(o)) => o.extend(values.iter()),
        (WcolColumn::F64 { values, .. }, Values::Float(o)) => o.extend(values.iter()),
        (
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                ..
            },
            Values::Bytes {
                offsets: o,
                bytes: b,
            },
        ) => {
            // A NULL row's span is not read: one the selection dropped may hold any.
            for (row, &p) in present.iter().enumerate() {
                if p != 0 {
                    b.extend_from_slice(wcol_data::utf8_span(offsets, lengths, bytes, row));
                }
                o.push(b.len() as u32);
            }
        }
        (
            WcolColumn::DictId {
                ids, dictionary, ..
            },
            values,
        ) => {
            for (&id, &p) in ids.iter().zip(present) {
                match p {
                    0 => push_null(values),
                    _ => push_entry(values, dictionary.as_entries(), id as usize),
                }
            }
        }
        (column, _) => unreachable!("{column:?} for the column's type"),
    }
}

/// A NULL row, as the oracle holds it: zero, or empty.
fn push_null(values: &mut Values) {
    match values {
        Values::Int(v) => v.push(0),
        Values::Float(v) => v.push(0.0),
        Values::Bytes { offsets, bytes } => offsets.push(bytes.len() as u32),
    }
}

/// Dictionary entry `id`.
fn push_entry(values: &mut Values, entries: Entries, id: usize) {
    fn entry<const N: usize>(entries: &[u8], id: usize) -> [u8; N] {
        entries[id * N..][..N].try_into().unwrap()
    }
    match (entries, values) {
        (Entries::Bools(e), Values::Int(o)) => o.push(i64::from(e[id])),
        (Entries::Int32(e), Values::Int(o)) => o.push(i64::from(i32::from_le_bytes(entry(e, id)))),
        (Entries::Int64(e), Values::Int(o)) => o.push(i64::from_le_bytes(entry(e, id))),
        (Entries::Float(e), Values::Float(o)) => {
            o.push(f64::from(f32::from_le_bytes(entry(e, id))))
        }
        (Entries::Double(e), Values::Float(o)) => o.push(f64::from_le_bytes(entry(e, id))),
        (Entries::Bytes(ends, data), Values::Bytes { offsets, bytes }) => {
            let start = id.checked_sub(1).map_or(0, |k| ends[k] as usize);
            bytes.extend(&data[start..ends[id] as usize]);
            offsets.push(bytes.len() as u32);
        }
        _ => unreachable!("entries of the column's type"),
    }
}

/// Values as the oracle holds them: a NULL row zero, or empty.
pub fn expected(physical: Physical, rows: &[Option<Value>]) -> Rows {
    let mut out = empty(physical);
    for row in rows {
        out.present.push(row.is_some());
        match (&mut out.values, row) {
            (values, None) => push_null(values),
            (Values::Int(v), Some(Value::Bool(b))) => v.push(i64::from(*b)),
            (Values::Int(v), Some(Value::Int32(x))) => v.push(i64::from(*x)),
            (Values::Int(v), Some(Value::Int64(x))) => v.push(*x),
            (Values::Float(v), Some(Value::Float(x))) => v.push(f64::from(*x)),
            (Values::Float(v), Some(Value::Double(x))) => v.push(*x),
            (Values::Bytes { offsets, bytes }, Some(Value::Bytes(b))) => {
                bytes.extend(b);
                offsets.push(bytes.len() as u32);
            }
            (_, value) => unreachable!("{value:?}"),
        }
    }
    out
}
