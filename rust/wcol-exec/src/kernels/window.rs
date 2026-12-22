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
/// window's order, its value, as wide as an integer sum's, with its presence, and a sliding
/// frame's float sum from it on ([`Sum::leaving`]).
pub const WINDOW_ROW_BYTES: usize = size_of::<usize>() + size_of::<i128>() + 1 + size_of::<f64>();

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
                            let to = (k as i64).saturating_add(by).saturating_add(past);
                            to.clamp(start as i64, end as i64) as usize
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
                    for from in taken.start..first {
                        frame.remove_first(arg, rows, &sorted[from..last]);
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
/// those, in `int` for an integer column.
///
/// A float sum is only ever added to: a value taken off one would leave behind what the sum
/// had rounded, or an infinity. So the frame's older rows are in `leaving`, the next to leave
/// last, each as the sum from it to the newest of them, and `float` sums the rows after those.
/// Once `leaving` is empty, the next row to leave moves the whole frame there. A row moves at
/// most once, so a wide frame costs no more than a narrow one.
#[derive(Default)]
struct Sum {
    rows: usize,
    count: usize,
    int: i128,
    float: f64,
    leaving: Vec<f64>,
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

    /// The frame without its first row. `frame` is its rows, all of which [`Self::add`] took,
    /// as places in `rows`.
    fn remove_first(&mut self, arg: Option<&PlainCol>, rows: &[usize], frame: &[usize]) {
        self.rows -= 1;
        let Some(col) = arg else {
            return;
        };
        let row = rows[frame[0]];
        let present = col.nulls[row] != 0;
        self.count -= usize::from(present);
        match &col.data {
            ColData::I64(values) if present => self.int -= i128::from(values[row]),
            ColData::Wide(values) if present => self.int -= values[row],
            ColData::F64(values) => {
                if self.leaving.is_empty() {
                    self.float = 0.0;
                    self.leaving.reserve_exact(frame.len());
                    let mut sum = 0.0;
                    self.leaving.extend(frame.iter().rev().map(|&at| {
                        if col.nulls[rows[at]] != 0 {
                            sum += values[rows[at]];
                        }
                        sum
                    }));
                }
                self.leaving.pop();
            }
            _ => {}
        }
    }

    /// The sum as a float. The column's type kept all but one of the three to zero, or two for
    /// a float one.
    fn float(&self) -> f64 {
        self.int as f64 + self.leaving.last().copied().unwrap_or(0.0) + self.float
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
            Self::Float(values, presence) => {
                let sum = frame.float();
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
