//! Window functions over a row query's rows, once all are in: each [`Window`] adds a column
//! whose value at a row is its function over the rows of the row's partition, in the window's
//! order.
//!
//! A window orders its rows as a sort does ([`super::sort`]): NULLs last unless asked first,
//! floats by `float_key`, text as bytes; a partition's keys compare so too, NULL equal to NULL.
//! Rows tied on every order key are peers: they share a rank, and the default frame ends at the
//! last of them. Rows a selection drops are in no partition, and do not go on.

use super::sort::{
    cmp_rows, plain_rows, push_ordered, push_wide_integer_column, ColData, PlainCol, RowSortKey,
};
use crate::program::types::{AggKind, Frame, Window, WindowFunction};
use wcol_data::OwnedWcolBatch;

/// What a window holds for each row besides the rows and their plain copies: its place in the
/// window's order, and its value, as wide as an integer sum's, with its presence.
pub const WINDOW_ROW_BYTES: usize = size_of::<usize>() + size_of::<i128>() + 1;

/// The selected rows of `batches`, which share their columns, in the order they came, each with
/// a column for each of `windows`. Dictionary ids resolve to their values, as a sort's do.
pub fn window_rows(
    batches: &[OwnedWcolBatch],
    windows: &[Window],
) -> Result<OwnedWcolBatch, String> {
    let (columns, selected, scope) = plain_rows(batches)?;
    let rows: Vec<usize> = (0..selected.len()).filter(|&row| selected[row]).collect();
    let mut out = OwnedWcolBatch::empty();
    out.set_scope(scope);
    push_ordered(&mut out, &columns, &rows)?;
    for window in windows {
        window_column(&columns, &rows, window)?.push(&mut out, window.column)?;
    }
    out.set_row_count(rows.len())
        .map_err(|err| err.to_string())?;
    Ok(out)
}

/// `window`'s value at each of `rows` of `columns`, in that order.
fn window_column(columns: &[PlainCol], rows: &[usize], window: &Window) -> Result<Values, String> {
    let slot = |column: u32| {
        (columns.iter().position(|col| col.id == column))
            .ok_or_else(|| format!("window column {column} was not decoded"))
    };
    let key = |key: RowSortKey| Ok((slot(key.column)?, key));
    let partition = (window.partition.iter())
        .map(|&column| {
            key(RowSortKey {
                column,
                descending: false,
                nulls_first: false,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let order = (window.order.iter())
        .map(|order| key(RowSortKey::of(order)?))
        .collect::<Result<Vec<_>, String>>()?;
    let arg = match window.function {
        WindowFunction::Aggregate {
            column: Some(column),
            ..
        }
        | WindowFunction::Shift { column, .. } => Some(&columns[slot(column)?]),
        _ => None,
    };
    let mut values = Values::of(window.function, arg, rows.len())?;
    // Places in `rows`, in the window's order: rows tied on every key keep the order they came.
    let keys = [&partition[..], &order[..]].concat();
    let mut sorted: Vec<usize> = (0..rows.len()).collect();
    sorted.sort_by(|&a, &b| cmp_rows(columns, &keys, rows[a], rows[b]));
    let tied = |keys: &[(usize, RowSortKey)], a: usize, b: usize| {
        cmp_rows(columns, keys, rows[a], rows[b]).is_eq()
    };
    let mut start = 0;
    while start < sorted.len() {
        let first = sorted[start];
        let end = start
            + (sorted[start..].iter())
                .take_while(|&&at| tied(&partition, first, at))
                .count();
        // The current row's peers are `peer_start..peer_end`, the `peers`th of them; the frame
        // holds the rows `taken`.
        let (mut peer_start, mut peer_end, mut peers) = (start, start, 0);
        let (mut taken, mut frame) = (start..start, Sum::default());
        for k in start..end {
            if k == peer_end {
                (peer_start, peers) = (k, peers + 1);
                peer_end = k
                    + 1
                    + (sorted[k + 1..end].iter())
                        .take_while(|&&at| tied(&order, sorted[k], at))
                        .count();
            }
            let at = sorted[k];
            match window.function {
                WindowFunction::RowNumber => values.set_int(at, k - start + 1),
                WindowFunction::Rank => values.set_int(at, peer_start - start + 1),
                WindowFunction::DenseRank => values.set_int(at, peers),
                WindowFunction::Aggregate {
                    kind,
                    frame: bounds,
                    ..
                } => {
                    // A frame starts and ends no earlier than the last row's did: each row
                    // joins the frame once and leaves it at most once.
                    let place = |bound: Option<i64>, edge: usize, past: i64| {
                        bound.map_or(edge, |by| {
                            (k as i64 + by + past).clamp(start as i64, end as i64) as usize
                        })
                    };
                    let (first, last) = match bounds {
                        Frame::Peers => (start, peer_end),
                        Frame::Rows {
                            start: from,
                            end: to,
                        } => {
                            let first = place(from, start, 0);
                            (first, place(to, end, 1).max(first))
                        }
                    };
                    for &row in &sorted[taken.end..last] {
                        frame.add(arg, rows[row]);
                    }
                    for &row in &sorted[taken.start..first] {
                        frame.remove(arg, rows[row]);
                    }
                    taken = first..last;
                    values.set_aggregate(at, kind, &frame);
                }
                WindowFunction::Shift { by, .. } => {
                    let to = (k as i64)
                        .checked_add(by)
                        .and_then(|to| usize::try_from(to).ok());
                    if let (Some(to), Some(arg)) = (to.filter(|to| (start..end).contains(to)), arg)
                    {
                        values.copy(at, arg, rows[sorted[to]]);
                    }
                }
            }
        }
        start = end;
    }
    Ok(values)
}

/// What a frame's rows sum to: how many there are, how many have a value, and the sum of
/// those, in `int` for an integer column and `float` for a float one.
#[derive(Default)]
struct Sum {
    rows: usize,
    count: usize,
    int: i128,
    float: f64,
}

impl Sum {
    fn add(&mut self, arg: Option<&PlainCol>, row: usize) {
        self.rows += 1;
        let Some(col) = arg.filter(|col| col.nulls[row] != 0) else {
            return;
        };
        self.count += 1;
        match &col.data {
            ColData::I64(values) => self.int += i128::from(values[row]),
            ColData::Wide(values) => self.int += values[row],
            ColData::F64(values) => self.float += values[row],
            // Only COUNT takes text ([`Values::of`]).
            ColData::Bytes { .. } => {}
        }
    }

    /// The frame without `row`, which [`Self::add`] took. A float sum of no value is exactly
    /// zero again, whatever its additions and removals rounded.
    fn remove(&mut self, arg: Option<&PlainCol>, row: usize) {
        self.rows -= 1;
        let Some(col) = arg.filter(|col| col.nulls[row] != 0) else {
            return;
        };
        self.count -= 1;
        match &col.data {
            ColData::I64(values) => self.int -= i128::from(values[row]),
            ColData::Wide(values) => self.int -= values[row],
            ColData::F64(_) if self.count == 0 => self.float = 0.0,
            ColData::F64(values) => self.float -= values[row],
            ColData::Bytes { .. } => {}
        }
    }
}

/// A window's column as it fills: counts and ranks, an integer sum, which may outgrow `i64`,
/// or a float sum or an average, each with whether a row's frame had a value; or another
/// row's number, with whether it has one.
enum Values {
    Int(Vec<i64>),
    Wide(Vec<i128>, Vec<u8>),
    Float(Vec<f64>, Vec<u8>),
}

impl Values {
    /// Room for `function`'s value at `rows` rows, `arg` the column it aggregates.
    fn of(function: WindowFunction, arg: Option<&PlainCol>, rows: usize) -> Result<Self, String> {
        let data = arg.map(|arg| &arg.data);
        let kind = match function {
            WindowFunction::Shift { .. } => {
                return match data {
                    Some(ColData::I64(_) | ColData::Wide(_)) => {
                        Ok(Self::Wide(vec![0; rows], vec![0; rows]))
                    }
                    Some(ColData::F64(_)) => Ok(Self::Float(vec![0.0; rows], vec![0; rows])),
                    _ => Err("a window LAG or LEAD of a column that is not a number".into()),
                }
            }
            WindowFunction::Aggregate { kind, column, .. } => {
                if (kind == AggKind::CountStar) != column.is_none() {
                    return Err(format!("window {kind:?} with the wrong column"));
                }
                kind
            }
            WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => {
                AggKind::CountStar
            }
        };
        Ok(match (kind, data) {
            (AggKind::CountStar | AggKind::Count, _) => Self::Int(vec![0; rows]),
            (AggKind::Sum, Some(ColData::I64(_) | ColData::Wide(_))) => {
                Self::Wide(vec![0; rows], vec![0; rows])
            }
            (AggKind::Sum, Some(ColData::F64(_)))
            | (AggKind::Avg, Some(ColData::I64(_) | ColData::Wide(_) | ColData::F64(_))) => {
                Self::Float(vec![0.0; rows], vec![0; rows])
            }
            (AggKind::Sum | AggKind::Avg, _) => {
                return Err(format!("window {kind:?} of a column that is not a number"))
            }
            (kind, _) => return Err(format!("{kind:?} is not a window function")),
        })
    }

    fn set_int(&mut self, at: usize, value: usize) {
        if let Self::Int(values) = self {
            values[at] = value as i64;
        }
    }

    /// `kind` of `frame`'s rows at `at`, as [`Self::of`] made room for it.
    fn set_aggregate(&mut self, at: usize, kind: AggKind, frame: &Sum) {
        let present = u8::from(frame.count > 0);
        match self {
            Self::Int(_) if kind == AggKind::CountStar => self.set_int(at, frame.rows),
            Self::Int(_) => self.set_int(at, frame.count),
            Self::Wide(values, presence) => (values[at], presence[at]) = (frame.int, present),
            // One of the two sums is zero: the column's type kept to the other.
            Self::Float(values, presence) => {
                let sum = frame.int as f64 + frame.float;
                values[at] = match kind {
                    AggKind::Avg => sum / frame.count.max(1) as f64,
                    _ => sum,
                };
                presence[at] = present;
            }
        }
    }

    /// `arg`'s value at `row` at `at`, as [`Self::of`] made room for it.
    fn copy(&mut self, at: usize, arg: &PlainCol, row: usize) {
        let present = arg.nulls[row];
        match (self, &arg.data) {
            (Self::Wide(values, presence), ColData::I64(from)) => {
                (values[at], presence[at]) = (i128::from(from[row]), present)
            }
            (Self::Wide(values, presence), ColData::Wide(from)) => {
                (values[at], presence[at]) = (from[row], present)
            }
            (Self::Float(values, presence), ColData::F64(from)) => {
                (values[at], presence[at]) = (from[row], present)
            }
            _ => {}
        }
    }

    fn push(self, out: &mut OwnedWcolBatch, column: u32) -> Result<(), String> {
        match self {
            Self::Int(values) => {
                let present = vec![1; values.len()];
                out.push_i64_column(column, values, present);
            }
            Self::Wide(values, present) => push_wide_integer_column(out, column, &values, present)?,
            Self::Float(values, present) => out.push_f64_column(column, values, present),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
