//! Window functions over a row query's rows, once all are in: each [`Window`] adds a column
//! whose value at a row is its function over the rows of the row's partition, in the window's
//! order.
//!
//! A window orders its rows as a sort does ([`super::sort`]): NULLs last unless asked first,
//! floats by `float_key`, text as bytes; a partition's keys compare so too, NULL equal to NULL.
//! Rows tied on every order key are peers: they share a rank, and the default frame ends at the
//! last of them. Rows a selection drops are in no partition, and do not go on.
//!
//! A rank with a limit ([`Window::at_most`]) keeps the first rows of each partition. A row past
//! it stays past it whatever rows come later, and neither counts for those before it, so the
//! rows need not all be in to drop it ([`cut`]).

use super::sort::{cmp_cell, cmp_rows, order_rows, ColData, GatheredRows, PlainCol, RowSortKey};
use crate::program::types::{AggKind, Frame, KeyOrder, Pick, Window, WindowFunction};
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::ops::Range;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::OwnedWcolBatch;

/// The most `window`'s values take for each row, each with whether it has one: a sum's, whatever
/// it sums, before it narrows; and the place of each row a limit keeps. Its order of the rows
/// takes a sort's room ([`SORT_ROW_BYTES`](super::sort::SORT_ROW_BYTES)), which a sliding float
/// sum ([`Sum::leaving`]), a sliding least value ([`Extremes`]) and integers as they narrow then
/// have.
pub fn window_row_bytes(window: &Window) -> usize {
    let kept = window.at_most.map_or(0, |_| size_of::<usize>());
    let value = match window.function {
        WindowFunction::RowNumber
        | WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::PercentRank
        | WindowFunction::CumeDist
        | WindowFunction::Ntile { .. }
        | WindowFunction::Aggregate {
            kind: AggKind::CountStar | AggKind::Count,
            ..
        } => size_of::<i64>(),
        WindowFunction::Aggregate { .. }
        | WindowFunction::Shift { .. }
        | WindowFunction::Pick { .. } => size_of::<i128>(),
    };
    1 + value + kept
}

/// The columns every one of `windows` partitions by: rows that differ on them share no
/// partition, so each such set of rows has its values without the others.
pub fn shared_partition(windows: &[Window]) -> Vec<u32> {
    let Some((first, rest)) = windows.split_first() else {
        return Vec::new();
    };
    (first.partition.iter().copied())
        .filter(|key| rest.iter().all(|window| window.partition.contains(key)))
        .collect()
}

/// Give `rows` a column for each of `windows`, its values over all of them. Under a limit only
/// the rows it keeps go on, in its window's order.
pub(crate) fn add_windows(rows: &mut GatheredRows, windows: &[Window]) -> WcolResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut kept = None;
    for window in windows {
        let mut sorted = rows.order();
        let values = window_column(&rows.columns, &mut sorted, window)?;
        if let Some(most) = window.at_most {
            let Values::Int(ranks) = &values else {
                return Err("a limit on a window that is not a rank".into());
            };
            sorted.retain(|&row| ranks[row] as u64 <= most);
            kept = Some(sorted);
        }
        rows.columns.push(values.column(window.column));
    }
    if let Some(kept) = kept {
        rows.keep(kept);
    }
    Ok(())
}

/// The rows of `batches`, a scan's, that `window`'s limit keeps, in its order, as one batch
/// without its column. Before any rows to come, it ranks them as it would beside those dropped:
/// rows tied on every key stay in the order they came.
pub fn cut(batches: Vec<OwnedWcolBatch>, window: &Window) -> WcolResult<OwnedWcolBatch> {
    let mut rows = GatheredRows::gather(batches, &[])?;
    add_windows(&mut rows, std::slice::from_ref(window))?;
    rows.columns.retain(|column| column.id != window.column);
    rows.into_batch()
}

/// `window`'s value at each row of `columns`. `sorted` is the rows as they came, which those
/// tied on every key of the window keep; it leaves them in the window's order.
fn window_column(
    columns: &[PlainCol],
    sorted: &mut [usize],
    window: &Window,
) -> WcolResult<Values> {
    let reads = Reads::of(columns, window)?;
    let mut values = Values::of(window.function, reads.arg, sorted.len())?;
    let keys = [&reads.partition[..], &reads.order[..]].concat();
    order_rows(sorted, columns, &keys);
    // Room for every row at once, where the sort's was: it never grows past it.
    let mut extremes = Extremes {
        places: VecDeque::with_capacity(match window.function {
            WindowFunction::Pick {
                row: Pick::Least | Pick::Greatest,
                ..
            } => sorted.len(),
            _ => 0,
        }),
        read: 0,
    };
    let mut start = 0;
    while start < sorted.len() {
        let first = sorted[start];
        let end = start
            + (sorted[start..].iter())
                .take_while(|&&at| reads.tied(&reads.partition, first, at))
                .count();
        extremes.clear(start);
        reads.fill_partition(
            window.function,
            sorted,
            start..end,
            &mut extremes,
            &mut values,
        )?;
        start = end;
    }
    Ok(values)
}

/// What a window reads of the rows' columns: its keys, each with its column's place, and its
/// function's operands.
struct Reads<'a> {
    columns: &'a [PlainCol],
    partition: Vec<(usize, RowSortKey)>,
    order: Vec<(usize, RowSortKey)>,
    arg: Option<&'a PlainCol>,
    /// What a shift gives a row with none to read.
    default: Option<&'a PlainCol>,
}

impl<'a> Reads<'a> {
    fn of(columns: &'a [PlainCol], window: &Window) -> WcolResult<Self> {
        let slot = |column: u32| {
            (columns.iter().position(|col| col.id == column))
                .ok_or_else(|| format!("window column {column} was not decoded"))
        };
        let key = |key: RowSortKey| Ok((slot(key.column)?, key));
        let partition = (window.partition.iter())
            .map(|&column| {
                key(RowSortKey {
                    column,
                    order: KeyOrder::ASCENDING,
                })
            })
            .collect::<WcolResult<Vec<_>>>()?;
        let order = (window.order.iter())
            .map(|order| key(RowSortKey::of(order)?))
            .collect::<WcolResult<Vec<_>>>()?;
        let read = |column: Option<u32>| match column {
            Some(column) => Ok(Some(&columns[slot(column)?])),
            None => WcolResult::Ok(None),
        };
        let (arg, default) = match window.function {
            WindowFunction::Aggregate { column, .. } => (read(column)?, None),
            WindowFunction::Shift {
                column, default, ..
            } => (read(Some(column))?, read(default)?),
            WindowFunction::Pick { column, .. } => (read(Some(column))?, None),
            WindowFunction::RowNumber
            | WindowFunction::Rank
            | WindowFunction::DenseRank
            | WindowFunction::PercentRank
            | WindowFunction::CumeDist
            | WindowFunction::Ntile { .. } => (None, None),
        };
        Ok(Self {
            columns,
            partition,
            order,
            arg,
            default,
        })
    }

    fn tied(&self, keys: &[(usize, RowSortKey)], a: usize, b: usize) -> bool {
        cmp_rows(self.columns, keys, a, b).is_eq()
    }

    /// `function`'s value into `values` at each row of one partition: those at the places
    /// `start..end` of `sorted`, the rows in the window's order.
    fn fill_partition(
        &self,
        function: WindowFunction,
        sorted: &[usize],
        Range { start, end }: Range<usize>,
        extremes: &mut Extremes,
        values: &mut Values,
    ) -> WcolResult<()> {
        let (arg, default) = (self.arg, self.default);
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
                        .take_while(|&&at| self.tied(&self.order, sorted[k], at))
                        .count();
            }
            let at = sorted[k];
            match function {
                WindowFunction::RowNumber => values.set_int(at, k - start + 1)?,
                WindowFunction::Rank => values.set_int(at, peer_start - start + 1)?,
                WindowFunction::DenseRank => values.set_int(at, peers)?,
                WindowFunction::Ntile { buckets } => {
                    values.set_int(at, bucket(k - start, end - start, buckets))?
                }
                WindowFunction::PercentRank => {
                    let others = (end - start - 1).max(1);
                    values.set_float(at, (peer_start - start) as f64 / others as f64)?;
                }
                WindowFunction::CumeDist => {
                    values.set_float(at, (peer_end - start) as f64 / (end - start) as f64)?
                }
                WindowFunction::Aggregate {
                    kind,
                    frame: bounds,
                    ..
                } => {
                    let rows = frame_rows(bounds, start..end, k, peer_end);
                    for &row in &sorted[taken.end..rows.end] {
                        frame.add(arg, row);
                    }
                    for from in taken.start..rows.start {
                        frame.remove_first(arg, &sorted[from..rows.end]);
                    }
                    taken = rows;
                    values.set_aggregate(at, kind, &frame);
                }
                WindowFunction::Pick {
                    row: pick,
                    frame: bounds,
                    ..
                } => {
                    let rows = frame_rows(bounds, start..end, k, peer_end);
                    if let Some(arg) = arg {
                        let row = match pick {
                            Pick::First => sorted[rows].first().copied(),
                            Pick::Last => sorted[rows].last().copied(),
                            Pick::Least => extremes.of(arg, sorted, rows, false),
                            Pick::Greatest => extremes.of(arg, sorted, rows, true),
                        };
                        if let Some(row) = row {
                            values.copy(at, arg, row)?;
                        }
                    }
                }
                WindowFunction::Shift { by, .. } => {
                    let to = (k as i64)
                        .checked_add(by)
                        .and_then(|to| usize::try_from(to).ok())
                        .filter(|to| (start..end).contains(to));
                    let (from, row) = to.map_or((default, at), |to| (arg, sorted[to]));
                    if let Some(from) = from {
                        values.copy(at, from, row)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// The NTILE of the row `at` places into a partition of `rows`, from 1. Of more buckets than
/// rows, each row is its own.
fn bucket(at: usize, rows: usize, buckets: NonZeroU64) -> usize {
    let buckets = usize::try_from(buckets.get()).map_or(rows, |buckets| buckets.min(rows));
    let (size, larger) = (rows / buckets, rows % buckets);
    let in_larger = larger * (size + 1);
    1 + if at < in_larger {
        at / (size + 1)
    } else {
        larger + (at - in_larger) / size
    }
}

/// The places in the window's order of the rows in the frame of the row at `k`, whose
/// `partition` it is in and whose last peer is before `peer_end`. A frame starts and ends no
/// earlier than the last row's did: each row joins it once and leaves it at most once.
fn frame_rows(frame: Frame, partition: Range<usize>, k: usize, peer_end: usize) -> Range<usize> {
    let place = |by: i64, past: i64| {
        let to = (k as i64).saturating_add(by).saturating_add(past);
        to.clamp(partition.start as i64, partition.end as i64) as usize
    };
    match frame {
        Frame::Peers => partition.start..peer_end,
        Frame::Rows { start, end } => {
            let first = start.map_or(partition.start, |by| place(by, 0));
            let last = end.map_or(partition.end, |by| place(by, 1));
            first..last.max(first)
        }
    }
}

/// Where a partition's sliding frame may yet have its least value, or its greatest: the places
/// in the window's order of its rows with a value, but those with one as good at a later place,
/// which outlasts them. So each is better than the next, and the first is the best. Each row
/// joins and leaves at most once, so a wide frame costs no more than a narrow one.
struct Extremes {
    places: VecDeque<usize>,
    /// The place after the last it has read.
    read: usize,
}

impl Extremes {
    /// Forget the last partition's rows, before the one that begins at `start`.
    fn clear(&mut self, start: usize) {
        self.places.clear();
        self.read = start;
    }

    /// The row with the best value of `col` in the frame at `places` of `sorted`, if any has
    /// one. A frame starts and ends no earlier than the one before it.
    fn of(
        &mut self,
        col: &PlainCol,
        sorted: &[usize],
        places: Range<usize>,
        greatest: bool,
    ) -> Option<usize> {
        // A NULL is never compared: it is skipped below.
        let order = KeyOrder {
            descending: greatest,
            nulls_first: false,
        };
        for place in self.read.max(places.start)..places.end {
            let row = sorted[place];
            if col.nulls[row] == 0 {
                continue;
            }
            let outlasts = |&last: &usize| cmp_cell(col, sorted[last], row, order).is_ge();
            while self.places.back().is_some_and(outlasts) {
                self.places.pop_back();
            }
            self.places.push_back(place);
        }
        self.read = self.read.max(places.end);
        while (self.places.front()).is_some_and(|&first| first < places.start) {
            self.places.pop_front();
        }
        self.places.front().map(|&place| sorted[place])
    }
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

    /// The frame without its first row. `frame` is its rows, all of which [`Self::add`] took.
    fn remove_first(&mut self, arg: Option<&PlainCol>, frame: &[usize]) {
        self.rows -= 1;
        let Some(col) = arg else {
            return;
        };
        let row = frame[0];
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
                        if col.nulls[at] != 0 {
                            sum += values[at];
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

/// A rank written to a column of another type. It has no size, so that a check of each row costs
/// it nothing.
struct Mistyped;

impl From<Mistyped> for WcolError {
    #[cold]
    #[inline(never)]
    fn from(_: Mistyped) -> Self {
        "a window's rank in a column of another type".into()
    }
}

impl Values {
    /// Room for `function`'s value at `rows` rows, `arg` the column it aggregates.
    fn of(function: WindowFunction, arg: Option<&PlainCol>, rows: usize) -> WcolResult<Self> {
        let data = arg.map(|arg| &arg.data);
        let kind = match function {
            WindowFunction::Shift { .. } | WindowFunction::Pick { .. } => {
                return match data {
                    Some(ColData::I64(_) | ColData::Wide(_)) => {
                        Ok(Self::Wide(vec![0; rows], vec![0; rows]))
                    }
                    Some(ColData::F64(_)) => Ok(Self::Float(vec![0.0; rows], vec![0; rows])),
                    _ => Err("a window takes values of a column that is not a number".into()),
                }
            }
            WindowFunction::Aggregate { kind, column, .. } => {
                if (kind == AggKind::CountStar) != column.is_none() {
                    return Err(format!("window {kind} with the wrong column").into());
                }
                kind
            }
            WindowFunction::RowNumber
            | WindowFunction::Rank
            | WindowFunction::DenseRank
            | WindowFunction::Ntile { .. } => AggKind::CountStar,
            WindowFunction::PercentRank | WindowFunction::CumeDist => {
                return Ok(Self::Float(vec![0.0; rows], vec![0; rows]))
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
                return Err(format!("window {kind} of a column that is not a number").into())
            }
            (kind, _) => return Err(format!("{kind} is not a window function").into()),
        })
    }

    /// A rank at `at`, for which [`Self::of`] made room.
    fn set_int(&mut self, at: usize, value: usize) -> Result<(), Mistyped> {
        let Self::Int(values) = self else {
            return Err(Mistyped);
        };
        values[at] = value as i64;
        Ok(())
    }

    /// A rank that is a fraction at `at`, for which [`Self::of`] made room.
    fn set_float(&mut self, at: usize, value: f64) -> Result<(), Mistyped> {
        let Self::Float(values, present) = self else {
            return Err(Mistyped);
        };
        (values[at], present[at]) = (value, 1);
        Ok(())
    }

    /// `kind` of `frame`'s rows at `at`, as [`Self::of`] made room for it.
    fn set_aggregate(&mut self, at: usize, kind: AggKind, frame: &Sum) {
        let present = u8::from(frame.count > 0);
        match self {
            Self::Int(values) => {
                let count = match kind {
                    AggKind::CountStar => frame.rows,
                    _ => frame.count,
                };
                values[at] = count as i64;
            }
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

    /// `column`'s value at `row` at `at`. The column holds what [`Self::of`]'s does: integers
    /// or floats.
    fn copy(&mut self, at: usize, column: &PlainCol, row: usize) -> Result<(), &'static str> {
        let present = column.nulls[row];
        match (self, &column.data) {
            (Self::Wide(values, presence), ColData::I64(from)) => {
                (values[at], presence[at]) = (i128::from(from[row]), present)
            }
            (Self::Wide(values, presence), ColData::Wide(from)) => {
                (values[at], presence[at]) = (from[row], present)
            }
            (Self::Float(values, presence), ColData::F64(from)) => {
                (values[at], presence[at]) = (from[row], present)
            }
            _ => return Err("a window's default is not of its column's type"),
        }
        Ok(())
    }

    /// The values as column `id`: an integer sum's as `i64` where every one fits.
    fn column(self, id: u32) -> PlainCol {
        let (data, nulls) = match self {
            Self::Int(values) => {
                let present = vec![1; values.len()];
                (ColData::I64(values), present)
            }
            Self::Wide(values, present)
                if values.iter().all(|&value| i64::try_from(value).is_ok()) =>
            {
                let values = values.iter().map(|&value| value as i64).collect();
                (ColData::I64(values), present)
            }
            Self::Wide(values, present) => (ColData::Wide(values), present),
            Self::Float(values, present) => (ColData::F64(values), present),
        };
        PlainCol { id, data, nulls }
    }
}

#[cfg(test)]
mod tests;
