//! Rows in the oracle's form, to compare with the engine's: the scanner's outputs, and the
//! values a synthetic chunk was written from.

use crate::oracle::{self, Column as Rows, Values};
use crate::support::file;
use crate::support::Value;
use wcol_engine::formats::parquet::schema::{Chunk as EngineChunk, Leaf};
use wcol_scanner_v2::column::{self, Data, Entries, Output};
use wcol_scanner_v2::encoding::Physical;
use wcol_scanner_v2::page::ColumnType;
use wcol_scanner_v2::Lookup;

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

/// What `out`'s rows index, for a column read alone: its byte arrays' values, at the front of
/// its string region `strings`, or its `dictionary`.
pub fn lookup<'a>(
    out: &Output,
    strings: &'a [u8],
    dictionary: Option<Entries<'a>>,
) -> Option<Lookup<'a>> {
    match out.data() {
        Data::Ids(_) => dictionary.map(Lookup::Dictionary),
        Data::Values(column::Values::Bytes { used, .. }) => {
            Some(Lookup::Strings(&strings[..*used]))
        }
        Data::Values(_) => None,
    }
}

/// Append a batch's first `n` rows of `out`, given what its rows index, dictionary ids
/// resolved.
pub fn append(rows: &mut Rows, out: &Output, n: usize, lookup: Option<Lookup>) {
    let present = &out.present()[..n];
    rows.present.extend(present.iter().map(|&p| p != 0));
    let start = |ends: &[u32], k: usize| k.checked_sub(1).map_or(0, |k| ends[k] as usize);
    match (out.data(), lookup) {
        (Data::Ids(ids), Some(Lookup::Dictionary(entries))) => {
            for (&id, &p) in ids[..n].iter().zip(present) {
                match p {
                    0 => push_null(&mut rows.values),
                    _ => push_entry(&mut rows.values, entries, id as usize),
                }
            }
        }
        (Data::Values(values), lookup) => match (values, &mut rows.values) {
            (column::Values::Bools(v), Values::Int(o)) => {
                o.extend(v[..n].iter().map(|&b| i64::from(b)))
            }
            (column::Values::Int32(v), Values::Int(o)) => {
                o.extend(v[..n].iter().map(|&x| i64::from(x)))
            }
            (column::Values::Int64(v), Values::Int(o)) => o.extend(&v[..n]),
            (column::Values::Float(v), Values::Float(o)) => {
                o.extend(v[..n].iter().map(|&x| f64::from(x)))
            }
            (column::Values::Double(v), Values::Float(o)) => o.extend(&v[..n]),
            (column::Values::Bytes { ends, .. }, Values::Bytes { offsets, bytes }) => {
                let Some(Lookup::Strings(data)) = lookup else {
                    panic!("byte-array values given {lookup:?}");
                };
                for row in 0..n {
                    bytes.extend(&data[start(ends, row)..ends[row] as usize]);
                    offsets.push(bytes.len() as u32);
                }
            }
            _ => unreachable!("values of the column's type"),
        },
        (Data::Ids(_), lookup) => panic!("ids given {lookup:?}"),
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

/// The engine's decoding of a synthetic chunk at `start` in `file`.
pub fn engine_rows(
    column: ColumnType,
    chunk: &crate::support::Chunk,
    start: usize,
    rows: u64,
) -> Rows {
    let width = match column.physical {
        Physical::FixedLenByteArray(n) => n as i32,
        _ => -1,
    };
    let leaf = Leaf {
        name: "synthetic".into(),
        physical: file::code(column.physical),
        type_length: width,
        max_def: u8::from(column.optional),
        max_rep: 0,
    };
    let spec = EngineChunk {
        leaf: 0,
        row_group: 0,
        codec: column.codec as i32,
        num_values: rows as i64,
        start: start as u64,
        compressed_size: chunk.bytes.len() as u64,
        uncompressed_size: chunk.uncompressed as u64,
        has_dictionary: chunk.dictionary,
        dictionary_bytes: None,
        has_page_index: false,
        rows: rows as i64,
        min_i64: None,
        max_i64: None,
        min_bytes: None,
        max_bytes: None,
        distinct_count: None,
    };
    oracle::chunk(&leaf, &spec, &chunk.bytes).unwrap()
}
