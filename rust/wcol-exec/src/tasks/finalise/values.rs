//! Final values: the merged groups of a finaliser's reducer, partial frames of its output schema,
//! as the rows the row tail reads, one per group. Each frame's groups are written into plain
//! columns as the frame lands, borrowed where it lies, so a group is held once, in the form the
//! rows take, and no frame is kept. The rules (the goldens, recorded from the old engine's
//! finaliser, hold them):
//!
//! - keys at columns `0..k`, then each aggregate's SQL value at `k + i`;
//! - rows in group-key order (NULL first, then by value), so the result does not depend on how
//!   groups were split across frames;
//! - a count (COUNT(*), COUNT, COUNT(DISTINCT), approx distinct's rounded estimate) is `i64`
//!   and never NULL;
//! - an integer SUM, MIN or MAX is `i64`, or exact decimal text when a SUM outgrows it; AVG and
//!   float aggregates are `f64`; any of these over no rows is NULL. A float SUM, MIN or MAX
//!   column whose every group is empty is typed as an integer, as the recorded answers have it;
//! - a key column is typed by its first non-NULL value, `i64` when all are NULL, or by the
//!   schema when there are no rows (which no step or sink sees: the tail drops empty batches).
//!
//! A query without GROUP BY always has one row, its counts 0 and the rest NULL: the reducer
//! outputs it.

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::frame::DecodeError;
use wcol_aggregate::schema::{read_key, Part, Schema};
use wcol_aggregate::sketch;
use wcol_aggregate::table::Batch;

use crate::kernels::sort::{
    cmp_rows, plain_col, push_bytes, push_ordered, push_resolved_null, ColData, PlainCol, Resolved,
    RowSortKey,
};
use wcol_data::OwnedWcolBatch;

use crate::tasks::reduce::frames;

const SUM: u8 = 2;
const MIN: u8 = 4;
const MAX: u8 = 5;
const AVG: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValuesError {
    /// A frame of the reducer's output that does not decode: a reducer bug.
    Frame(DecodeError),
    /// Rows the batch cannot hold, such as text past 4 GiB.
    Batch(String),
}

/// The groups of the frames pushed so far, as final values: a plain column per key part, then
/// one per aggregate, in the sort kernel's form, which orders and writes them.
pub(crate) struct FinalValues {
    schema: Schema,
    /// Each column's type, and whether it is an integer one when its every row is NULL: typed
    /// by its first non-NULL value (a key part), or as the recorded answers have it (a float
    /// SUM, MIN or MAX).
    kinds: Vec<(Resolved, bool)>,
    columns: Vec<PlainCol>,
    rows: usize,
}

impl FinalValues {
    /// No groups yet, of frames of `schema`, the reducer's output schema.
    pub(crate) fn new(schema: Schema) -> Self {
        let keys = (0..schema.key_parts()).map(|part| {
            let bit = 1 << part;
            let kind = if schema.string_keys() & bit != 0 {
                Resolved::Bytes
            } else if schema.float_keys() & bit != 0 {
                Resolved::F64
            } else {
                Resolved::I64
            };
            (kind, true)
        });
        let aggregates = schema.aggs().iter().zip(schema.specs()).map(|(&g, spec)| {
            let extreme = matches!(spec.kind, SUM | MIN | MAX);
            match g {
                Agg::Count | Agg::Sketch => (Resolved::I64, false),
                Agg::SumInt | Agg::MinInt | Agg::MaxInt if extreme => (Resolved::Wide, false),
                _ => (Resolved::F64, extreme),
            }
        });
        let kinds: Vec<(Resolved, bool)> = keys.chain(aggregates).collect();
        Self {
            columns: empty(&kinds),
            kinds,
            schema,
            rows: 0,
        }
    }

    /// Write the groups of `payload`, a partial frame, onto the columns. Nothing of it is kept:
    /// a sketch is read to its estimate here.
    pub(crate) fn push(&mut self, payload: &[u8]) -> Result<(), ValuesError> {
        let frame = frames::decode(&self.schema, payload).map_err(ValuesError::Frame)?;
        self.push_groups(frame.groups())
    }

    /// `groups`, of the schema, read where they lie: a decoded frame's, or those a reducer has
    /// staged for its next frame.
    pub(crate) fn push_groups(&mut self, groups: Batch<'_>) -> Result<(), ValuesError> {
        let schema = &self.schema;
        let rw = schema.row_words();
        let (keys, aggregates) = self.columns.split_at_mut(schema.key_parts());
        for row in 0..groups.len() {
            for (part, column) in read_key(schema, groups.key(row)).zip(keys.iter_mut()) {
                push_part(column, part)?;
            }
            let words = &groups.rows[row * rw..][..rw];
            let cells = agg::spans(schema.aggs()).zip(schema.specs());
            for (((g, span), spec), column) in cells.zip(aggregates.iter_mut()) {
                push_state(column, g, spec.kind, &words[span], groups.sketches)?;
            }
        }
        self.rows += groups.len();
        Ok(())
    }

    /// The rows pushed so far, in group-key order; the columns start again empty.
    pub(crate) fn take(&mut self) -> Result<OwnedWcolBatch, ValuesError> {
        let mut columns = std::mem::replace(&mut self.columns, empty(&self.kinds));
        let rows = std::mem::take(&mut self.rows);
        for (column, &(_, null_integer)) in columns.iter_mut().zip(&self.kinds) {
            if null_integer && rows > 0 && column.nulls.iter().all(|&v| v == 0) {
                column.data = ColData::I64(vec![0; rows]);
            }
        }
        let keys: Vec<(usize, RowSortKey)> = (0..self.schema.key_parts())
            .map(|part| {
                let key = RowSortKey {
                    column: part as u32,
                    descending: false,
                    nulls_first: true,
                };
                (part, key)
            })
            .collect();
        let mut order: Vec<usize> = (0..rows).collect();
        order.sort_unstable_by(|&a, &b| cmp_rows(&columns, &keys, a, b));
        let mut batch = OwnedWcolBatch::empty();
        push_ordered(&mut batch, &columns, &order).map_err(ValuesError::Batch)?;
        batch
            .set_row_count(rows)
            .map_err(|e| ValuesError::Batch(e.to_string()))?;
        Ok(batch)
    }
}

fn empty(kinds: &[(Resolved, bool)]) -> Vec<PlainCol> {
    kinds
        .iter()
        .enumerate()
        .map(|(id, &(kind, _))| plain_col(id as u32, kind))
        .collect()
}

/// A key part onto its column, of the part's type (the schema's).
fn push_part(column: &mut PlainCol, part: Part<'_>) -> Result<(), ValuesError> {
    let pushed = match (part, &mut column.data) {
        (Part::Null, _) => push_resolved_null(column),
        (Part::Bytes(bytes), ColData::Bytes { .. }) => push_bytes(column, bytes, 1),
        (Part::Int(value), ColData::I64(values)) => {
            values.push(value);
            column.nulls.push(1);
            Ok(())
        }
        (Part::Float(value), ColData::F64(values)) => {
            values.push(value);
            column.nulls.push(1);
            Ok(())
        }
        _ => Err("a key part is not its schema's type".to_string()),
    };
    pushed.map_err(ValuesError::Batch)
}

/// An aggregate's SQL value onto its column: its state in `words`, a sketch's bytes in
/// `sketches`.
fn push_state(
    column: &mut PlainCol,
    g: Agg,
    kind: u8,
    words: &[u64],
    sketches: &[u8],
) -> Result<(), ValuesError> {
    let state = agg::read(g, words);
    let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
    let present = u8::from(count > 0);
    match &mut column.data {
        ColData::I64(values) => {
            values.push(match (g, count) {
                (_, 0) => 0,
                (Agg::Sketch, _) => {
                    sketch::estimate(agg::sketch_in(words, sketches)).round() as i64
                }
                (_, count) => count as i64,
            });
            column.nulls.push(1);
        }
        ColData::Wide(values) => {
            values.push(match state {
                State::Int { count: 1.., value } => value,
                _ => 0,
            });
            column.nulls.push(present);
        }
        ColData::F64(values) => {
            values.push(match (state, kind) {
                (State::Int { count: 0, .. } | State::Float { count: 0, .. }, _) => 0.0,
                (State::Int { count, value }, AVG) => value as f64 / count as f64,
                (State::Float { count, value }, AVG) => value / count as f64,
                (State::Float { value, .. }, _) => value,
                (State::Int { value, .. }, _) => value as f64,
                (State::Count(_), _) => 0.0,
            });
            column.nulls.push(present);
        }
        ColData::Bytes { .. } => {
            return Err(ValuesError::Batch("an aggregate's column is text".into()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
