//! The oracle scanner v2 is checked against: the current engine scanner, decoding one column
//! at a time to its logical values (dictionary ids resolved), and DuckDB's cached answers that
//! check the oracle itself.

pub mod engine;

use std::collections::HashSet;

use wcol_engine::formats::parquet::schema::{Chunk, Leaf};
use wcol_engine::formats::parquet::ScanValueMode;
use wcol_engine::stream::batch::DictEntries;

/// A column's logical values. A NULL row holds zero, or an empty string.
#[derive(Debug, PartialEq)]
pub enum Values {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bytes { offsets: Vec<u32>, bytes: Vec<u8> },
}

#[derive(Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub values: Values,
    pub present: Vec<bool>,
}

/// Leaf `leaf` of `file`, every row group, as the engine decodes it.
pub fn column(file: &engine::File, leaf: usize) -> Result<Column, String> {
    let spec = &file.plan.leaves[leaf];
    let mut column = empty(spec);
    for chunk in file.chunks(leaf) {
        decode(spec, chunk, file.chunk_bytes(chunk), &mut column)?;
    }
    Ok(column)
}

/// One column chunk, `bytes`, as the engine decodes it.
pub fn chunk(spec: &Leaf, chunk: &Chunk, bytes: &[u8]) -> Result<Column, String> {
    let mut column = empty(spec);
    decode(spec, chunk, bytes, &mut column)?;
    Ok(column)
}

fn empty(spec: &Leaf) -> Column {
    let values = match spec.physical {
        4 | 5 => Values::Float(Vec::new()),
        6 | 7 => Values::Bytes {
            offsets: vec![0],
            bytes: Vec::new(),
        },
        _ => Values::Int(Vec::new()),
    };
    Column {
        name: spec.name.clone(),
        values,
        present: Vec::new(),
    }
}

fn decode(spec: &Leaf, chunk: &Chunk, bytes: &[u8], column: &mut Column) -> Result<(), String> {
    let mut batch = engine::Batch::default();
    engine::decode_chunk(spec, chunk, bytes, 32_768, &mut batch, |b| {
        append(&mut column.values, &mut column.present, b)
    })
}

/// The first row where `ours` and the engine's differ, if any. Floats compare by bits.
pub fn first_difference(ours: &Column, engine: &Column) -> Option<String> {
    let rows = ours.present.len().max(engine.present.len());
    let value = |c: &Column, row: usize| -> Option<String> {
        Some(match &c.values {
            Values::Int(v) => v.get(row)?.to_string(),
            Values::Float(v) => format!("{:x}", v.get(row)?.to_bits()),
            Values::Bytes { offsets, bytes } => {
                let (start, end) = (*offsets.get(row)?, *offsets.get(row + 1)?);
                format!("{:?}", &bytes[start as usize..end as usize])
            }
        })
    };
    (0..rows).find_map(|row| {
        let ours = (ours.present.get(row), value(ours, row));
        let theirs = (engine.present.get(row), value(engine, row));
        (ours != theirs).then(|| format!("row {row}: ours {ours:?}, engine {theirs:?}"))
    })
}

/// Append a batch's rows, resolving dictionary ids and zeroing NULL rows.
fn append(values: &mut Values, present: &mut Vec<bool>, b: &engine::Batch) {
    let start = present.len();
    present.extend(b.nulls.iter().map(|&n| n != 0));
    let rows = start..present.len();
    let ids = || b.ids.iter().zip(&present[rows.clone()]);
    match (values, b.mode.expect("a batch has a mode"), &b.dictionary) {
        (Values::Int(out), ScanValueMode::MaterializedI64, _) => out.extend(
            b.ints
                .iter()
                .zip(&present[rows.clone()])
                .map(|(&v, &p)| if p { v } else { 0 }),
        ),
        (Values::Float(out), ScanValueMode::MaterializedF64, _) => out.extend(
            b.floats
                .iter()
                .zip(&present[rows.clone()])
                .map(|(&v, &p)| if p { v } else { 0.0 }),
        ),
        (Values::Bytes { offsets, bytes }, ScanValueMode::PlainUtf8, _) => {
            for (i, &p) in present[rows.clone()].iter().enumerate() {
                if p {
                    bytes.extend_from_slice(
                        &b.bytes[b.offsets[i] as usize..b.offsets[i + 1] as usize],
                    );
                }
                offsets.push(bytes.len() as u32);
            }
        }
        (
            Values::Bytes { offsets, bytes },
            ScanValueMode::DictionaryIds,
            Some(DictEntries::Bytes {
                offsets: o,
                bytes: d,
            }),
        ) => {
            for (&id, &p) in ids() {
                if p {
                    let id = id as usize;
                    bytes.extend_from_slice(&d[o[id] as usize..o[id + 1] as usize]);
                }
                offsets.push(bytes.len() as u32);
            }
        }
        (Values::Int(out), ScanValueMode::DictionaryIds, Some(DictEntries::Int(d))) => {
            out.extend(ids().map(|(&id, &p)| if p { d[id as usize] } else { 0 }))
        }
        (Values::Float(out), ScanValueMode::DictionaryIds, Some(DictEntries::Float(d))) => {
            out.extend(ids().map(|(&id, &p)| if p { d[id as usize] } else { 0.0 }))
        }
        (values, mode, _) => panic!("a {mode:?} batch for {values:?}"),
    }
}

/// The fingerprint DuckDB's cached answers hold for a column (see `duckdb_answers.py`): its
/// non-NULL count, then an integer column's sum and XOR, a byte column's total length and
/// distinct values, or a float column's minimum and maximum.
pub fn fingerprint(column: &Column) -> String {
    let count = column.present.iter().filter(|&&p| p).count();
    match &column.values {
        Values::Int(v) => {
            let sum: i128 = v.iter().map(|&x| i128::from(x)).sum();
            let xor = v.iter().fold(0i64, |a, &x| a ^ x);
            format!("{}|int|{count}|{sum}|{xor}", column.name)
        }
        Values::Bytes { offsets, bytes } => {
            let strings = offsets.windows(2).zip(&column.present);
            let distinct: HashSet<&[u8]> = strings
                .filter(|(_, &p)| p)
                .map(|(w, _)| &bytes[w[0] as usize..w[1] as usize])
                .collect();
            format!(
                "{}|bytes|{count}|{}|{}",
                column.name,
                bytes.len(),
                distinct.len()
            )
        }
        Values::Float(v) => {
            let present = v
                .iter()
                .zip(&column.present)
                .filter(|(_, &p)| p)
                .map(|(&x, _)| x);
            let (min, max) = present.fold((None::<f64>, None::<f64>), |(lo, hi), x| {
                (
                    Some(lo.map_or(x, |l| l.min(x))),
                    Some(hi.map_or(x, |h| h.max(x))),
                )
            });
            let show = |x: Option<f64>| x.map_or(String::new(), |x| format!("{x:?}"));
            format!("{}|float|{count}|{}|{}", column.name, show(min), show(max))
        }
    }
}
