//! Final values: the merged groups of a finaliser's reducer, v2 frames of its output schema,
//! as the rows the row tail reads, one per group. The engine's finaliser
//! (`finalized_groups_batch`) is the reference, rule for rule:
//!
//! - keys at columns `0..k`, then each aggregate's SQL value at `k + i`;
//! - rows in group-key order (NULL first, then by value), so the result does not depend on how
//!   groups were split across frames;
//! - a count (COUNT(*), COUNT, COUNT(DISTINCT), approx distinct's rounded estimate) is `i64`
//!   and never NULL;
//! - an integer SUM, MIN or MAX is `i64`, or exact decimal text when a SUM outgrows it; AVG and
//!   float aggregates are `f64`; any of these over no rows is NULL. A column whose every group
//!   is empty is typed as an integer, as the engine has no flag to tell it otherwise;
//! - a key column is typed by its first non-NULL value, `i64` when all are NULL, or by the
//!   schema when there are no rows.
//!
//! A query without GROUP BY always has one row, its counts 0 and the rest NULL: the reducer
//! outputs it.

use std::cmp::Ordering;

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::frame::DecodeError;
use wcol_aggregate::schema::{read_key, Part, Schema};

use wcol_aggregate::hll::Hll;
use wcol_data::OwnedWcolBatch;
use wcol_engine::for_v2::query::push_wide_integer_column;

use crate::reducer_v2::frames;

const SUM: u8 = 2;
const AVG: u8 = 3;
const MIN: u8 = 4;
const MAX: u8 = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValuesError {
    /// A frame of the reducer's output that does not decode: a reducer bug.
    Frame(DecodeError),
    /// An approx distinct's sketch the engine's decoder rejects.
    Sketch(String),
    /// Rows the batch cannot hold, such as text past 4 GiB.
    Batch(String),
}

/// A row: its frame, its index there, and its key's parts.
struct Row<'p> {
    frame: usize,
    index: usize,
    key: Vec<Part<'p>>,
}

/// The rows of `payloads`, frames of `schema` (the reducer's output schema).
pub fn final_values(schema: &Schema, payloads: &[&[u8]]) -> Result<OwnedWcolBatch, ValuesError> {
    let frames = payloads
        .iter()
        .map(|payload| frames::decode(schema, payload).map_err(ValuesError::Frame))
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows: Vec<Row> = frames
        .iter()
        .enumerate()
        .flat_map(|(f, d)| {
            (0..d.len()).map(move |index| Row {
                frame: f,
                index,
                key: read_key(schema, d.key(index)).collect(),
            })
        })
        .collect();
    rows.sort_unstable_by(|a, b| cmp_key(&a.key, &b.key));
    let mut batch = OwnedWcolBatch::empty();
    let k = schema.key_parts();
    for part in 0..k {
        push_key_column(&mut batch, schema, part, rows.iter().map(|r| r.key[part]));
    }
    for (i, ((g, span), spec)) in agg::spans(schema.aggs()).zip(schema.specs()).enumerate() {
        let column = (k + i) as u32;
        let cells = rows.iter().map(|r| {
            let d = &frames[r.frame];
            let w = &d.row(r.index)[span.clone()];
            (agg::read(g, w), w, d.sketches())
        });
        push_aggregate_column(&mut batch, column, g, spec.kind, cells)?;
    }
    batch
        .set_row_count(rows.len())
        .map_err(|e| ValuesError::Batch(e.to_string()))?;
    Ok(batch)
}

/// The engine's key order: part by part, NULL first, then by value. A part has one type.
fn cmp_key(a: &[Part], b: &[Part]) -> Ordering {
    let part = |a: &Part, b: &Part| match (a, b) {
        (Part::Null, Part::Null) => Ordering::Equal,
        (Part::Null, _) => Ordering::Less,
        (_, Part::Null) => Ordering::Greater,
        (Part::Int(a), Part::Int(b)) => a.cmp(b),
        (Part::Float(a), Part::Float(b)) => a.total_cmp(b),
        (Part::Bytes(a), Part::Bytes(b)) => a.cmp(b),
        _ => Ordering::Equal,
    };
    a.iter()
        .zip(b)
        .map(|(a, b)| part(a, b))
        .find(|o| o.is_ne())
        .unwrap_or(Ordering::Equal)
}

fn push_key_column<'p>(
    batch: &mut OwnedWcolBatch,
    schema: &Schema,
    part: usize,
    parts: impl Iterator<Item = Part<'p>> + Clone,
) {
    let column = part as u32;
    let valid = |parts: &mut dyn Iterator<Item = Part<'p>>| {
        parts.map(|p| u8::from(p != Part::Null)).collect::<Vec<_>>()
    };
    let bit = 1 << part;
    let first = parts.clone().find(|p| *p != Part::Null);
    match first {
        Some(Part::Bytes(_)) => {
            let (mut offsets, mut bytes) = (vec![0], Vec::new());
            for p in parts.clone() {
                if let Part::Bytes(b) = p {
                    bytes.extend_from_slice(b);
                }
                offsets.push(bytes.len() as u32);
            }
            batch.push_utf8_column(column, offsets, bytes, valid(&mut parts.clone()));
        }
        Some(Part::Float(_)) => {
            let values = parts.clone().map(|p| match p {
                Part::Float(v) => v,
                _ => 0.0,
            });
            batch.push_f64_column(column, values.collect(), valid(&mut parts.clone()));
        }
        Some(Part::Int(_)) => {
            let values = parts.clone().map(|p| match p {
                Part::Int(v) => v,
                _ => 0,
            });
            batch.push_i64_column(column, values.collect(), valid(&mut parts.clone()));
        }
        // All NULL: an integer column. No rows: the schema's type.
        None | Some(Part::Null) => match parts.clone().next() {
            None if schema.string_keys() & bit != 0 => {
                batch.push_utf8_column(column, vec![0], Vec::new(), Vec::new());
            }
            None if schema.float_keys() & bit != 0 => {
                batch.push_f64_column(column, Vec::new(), Vec::new());
            }
            _ => {
                let n = parts.count();
                batch.push_i64_column(column, vec![0; n], vec![0; n]);
            }
        },
    }
}

/// One aggregate's column: each row's state, its words and its frame's sketches.
fn push_aggregate_column<'a>(
    batch: &mut OwnedWcolBatch,
    column: u32,
    g: Agg,
    kind: u8,
    cells: impl Iterator<Item = (State, &'a [u64], &'a [u8])> + Clone,
) -> Result<(), ValuesError> {
    let count = |s: &State| match *s {
        State::Count(c) | State::Int { count: c, .. } | State::Float { count: c, .. } => c,
    };
    let valid: Vec<u8> = cells
        .clone()
        .map(|(s, ..)| u8::from(count(&s) > 0))
        .collect();
    if matches!(g, Agg::Count | Agg::Sketch) {
        let values = cells
            .map(|(s, w, sketches)| match (g, count(&s)) {
                (_, 0) => Ok(0),
                (Agg::Sketch, _) => {
                    let (hll, _) =
                        Hll::decode(agg::sketch_in(w, sketches)).map_err(ValuesError::Sketch)?;
                    Ok(hll.estimate().round() as i64)
                }
                (_, c) => Ok(c as i64),
            })
            .collect::<Result<_, _>>()?;
        batch.push_i64_column(column, values, vec![1; valid.len()]);
        return Ok(());
    }
    let int = matches!(g, Agg::SumInt | Agg::MinInt | Agg::MaxInt);
    // The engine types a column by its first non-empty state: an all-empty one is an integer.
    let integer = int || valid.iter().all(|&v| v == 0);
    if integer && matches!(kind, SUM | MIN | MAX) {
        let wide: Vec<i128> = cells
            .map(|(s, ..)| match s {
                State::Int { count: 1.., value } => value,
                _ => 0,
            })
            .collect();
        return push_wide_integer_column(batch, column, &wide, valid).map_err(ValuesError::Batch);
    }
    let values = cells
        .map(|(s, ..)| match (s, kind) {
            (State::Int { count: 0, .. } | State::Float { count: 0, .. }, _) => 0.0,
            (State::Int { count, value }, AVG) => value as f64 / count as f64,
            (State::Float { count, value }, AVG) => value / count as f64,
            (State::Float { value, .. }, _) => value,
            (State::Int { value, .. }, _) => value as f64,
            (State::Count(_), _) => 0.0,
        })
        .collect();
    batch.push_f64_column(column, values, valid);
    Ok(())
}

#[cfg(test)]
mod tests;
