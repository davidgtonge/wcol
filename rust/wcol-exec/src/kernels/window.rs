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
//! rows need not all be in to drop it ([`cut`]), nor all in one place ([`first_rows`]).

use super::sort::{
    cmp_cell, cmp_rows, order_rows, ColData, GatheredRows, PlainCol, RowSortKey, OWN_DEFAULT,
};
use crate::program::types::{Frame, KeyOrder, Pick, Rank, Window, WindowAggregate, WindowFunction};
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::ops::Range;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::mask::for_each_set;
use wcol_data::{OwnedWcolBatch, SelectionMask, WcolBatch, WcolColumn};

/// The most `window`'s values take for each row, each with whether it has one: a sum's, whatever
/// it sums, before it narrows; and the place of each row a limit keeps. A window of texts holds
/// the 4 bytes of a row's number there and no text, however long: the texts stay once in the
/// column it reads ([`ColData::Picked`]). Its order of the rows takes a sort's room
/// ([`SORT_ROW_BYTES`](super::sort::SORT_ROW_BYTES)), which a sliding float sum
/// ([`Sum::leaving`]), a sliding least value ([`Extremes`]) and integers as they narrow then have.
pub fn window_row_bytes(window: &Window) -> usize {
    let kept = window.at_most().map_or(0, |_| size_of::<usize>());
    let value = match window.function {
        WindowFunction::Rank { .. }
        | WindowFunction::PercentRank
        | WindowFunction::CumeDist
        | WindowFunction::Ntile { .. }
        | WindowFunction::Aggregate {
            of: WindowAggregate::CountStar | WindowAggregate::Count(_),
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

/// [`add_windows`] of rows that then leave, first put in the first window's order where that
/// [saves reads](saves_reads): they leave in it. Rows in order already are not copied, nor those a
/// limit drops, nor beside a column that has another's texts.
pub(crate) fn add_last_windows(rows: &mut GatheredRows, windows: &[Window]) -> WcolResult<()> {
    let limited = windows.iter().any(|window| window.at_most().is_some());
    let arranges = !rows.is_empty() && !limited && rows.owns_texts();
    let first = (windows.first()).filter(|_| arranges && saves_reads(rows.columns.len(), windows));
    let Some(first) = first else {
        return add_windows(rows, windows);
    };
    let sorted = order_of(rows, &Reads::of(&rows.columns, first)?);
    rows.arrange(&sorted)?;
    drop(sorted);
    let arranged = rows.order();
    add_each(rows, windows, Some((first, arranged)))
}

/// Whether putting rows of `columns` columns in the order of the first of `windows` saves more
/// than it takes. It reads each column once from all over memory, as every window of that order
/// otherwise does each column it reads.
fn saves_reads(columns: usize, windows: &[Window]) -> bool {
    let alike = (windows.iter()).take_while(|window| same_order(&windows[0], window));
    alike.map(|window| window.inputs().count()).sum::<usize>() >= columns
}

/// Give `rows` a column for each of `windows`, its values over all of them. Under a limit only
/// the rows it keeps go on, in its window's order.
pub(crate) fn add_windows(rows: &mut GatheredRows, windows: &[Window]) -> WcolResult<()> {
    add_each(rows, windows, None)
}

/// [`add_windows`], `last` a window's order of the rows, for the next to take if it has the same
/// keys.
fn add_each<'w>(
    rows: &mut GatheredRows,
    windows: &'w [Window],
    mut last: Option<(&'w Window, Vec<usize>)>,
) -> WcolResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut kept = None;
    for window in windows {
        let reads = Reads::of(&rows.columns, window)?;
        let mut sorted = match last.take() {
            Some((last, sorted)) if same_order(last, window) => sorted,
            // Let go first: the room is for one order at a time.
            other => {
                drop(other);
                order_of(rows, &reads)
            }
        };
        let values = window_column(&reads, &sorted, window.function)?;
        if let Some(most) = window.at_most() {
            let Values::Int(ranks) = &values else {
                return Err("a rank whose values are not integers".into());
            };
            sorted.retain(|&row| ranks[row] as u64 <= most);
            kept = Some(sorted);
        } else {
            last = Some((window, sorted));
        }
        rows.columns.push(values.column(window.column));
    }
    if let Some(kept) = kept {
        rows.keep(kept);
    }
    Ok(())
}

/// `rows` in the order of the window that `reads` its keys of them.
fn order_of(rows: &GatheredRows, reads: &Reads<'_>) -> Vec<usize> {
    let mut sorted = rows.order();
    let keys = [&reads.partition[..], &reads.order[..]].concat();
    order_rows(&mut sorted, &rows.columns, &keys);
    sorted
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

/// Those `window`'s limit keeps of the rows `selected` selects of `view`, mask words of its rows,
/// or of all of them without: the rows [`cut`] would keep, found by the window's keys before any
/// row is copied.
pub(crate) fn first_rows(
    view: &WcolBatch<'_>,
    selected: Option<&[u32]>,
    window: &Window,
) -> WcolResult<SelectionMask> {
    let mut rows = Vec::with_capacity(view.row_count);
    match selected {
        Some(words) => for_each_set(words, |row| rows.push(row)),
        None => rows.extend(0..view.row_count),
    }
    let is_key = |column: &&WcolColumn<'_>| window.inputs().any(|key| key == column.column());
    let columns: Vec<_> = view.columns.iter().filter(is_key).copied().collect();
    let keys = WcolBatch::new(view.row_count, view.dict_scope, &columns)?;
    let mut ranked = GatheredRows::gather(vec![OwnedWcolBatch::from_view(&keys, selected)?], &[])?;
    add_windows(&mut ranked, std::slice::from_ref(window))?;
    let mut kept = SelectionMask::with_rows(view.row_count);
    for at in ranked.order() {
        kept.set_selected(rows[at], true);
    }
    Ok(kept)
}

/// Whether `a` and `b` order the rows alike.
fn same_order(a: &Window, b: &Window) -> bool {
    a.partition == b.partition && a.order == b.order
}

/// `function`'s value at each row, of what it `reads`. `sorted` is the rows in its window's
/// order, those tied on every key as they came.
fn window_column(
    reads: &Reads<'_>,
    sorted: &[usize],
    function: WindowFunction,
) -> WcolResult<Values> {
    let mut values = Values::of(function, reads, sorted.len())?;
    // Room for every row at once, where the sort's was: it never grows past it.
    let mut extremes = Extremes {
        places: VecDeque::with_capacity(match function {
            WindowFunction::Pick { row, .. } if !matches!(row, Pick::First | Pick::Last) => {
                sorted.len()
            }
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
        reads.fill_partition(function, sorted, start..end, &mut extremes, &mut values)?;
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
    /// The place of the column its values are of.
    arg: Option<usize>,
    /// That of what a shift gives a row with none to read.
    default: Option<usize>,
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
            Some(column) => slot(column).map(Some),
            None => Ok(None),
        };
        let (arg, default) = match window.function {
            WindowFunction::Aggregate { of, .. } => (read(of.column())?, None),
            WindowFunction::Shift {
                column, default, ..
            } => (read(Some(column))?, read(default)?),
            WindowFunction::Pick { column, .. } => (read(Some(column))?, None),
            WindowFunction::Rank { .. }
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
        let column = |place: usize| &self.columns[place];
        let (arg, default) = (self.arg.map(column), self.default.map(column));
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
                WindowFunction::Rank { rank, .. } => values.set_int(
                    at,
                    match rank {
                        Rank::RowNumber => k - start + 1,
                        Rank::Rank => peer_start - start + 1,
                        Rank::DenseRank => peers,
                    },
                )?,
                WindowFunction::Ntile { buckets } => {
                    values.set_int(at, bucket(k - start, end - start, buckets))?
                }
                WindowFunction::PercentRank => {
                    let others = (end - start - 1).max(1);
                    values.set_float(at, (peer_start - start) as f64 / others as f64, 1)?;
                }
                WindowFunction::CumeDist => {
                    values.set_float(at, (peer_end - start) as f64 / (end - start) as f64, 1)?
                }
                WindowFunction::Aggregate { of, frame: bounds } => {
                    let rows = frame_rows(bounds, start..end, k, peer_end);
                    for &row in &sorted[taken.end..rows.end] {
                        frame.add(arg, row);
                    }
                    for from in taken.start..rows.start {
                        frame.remove_first(arg, &sorted[from..rows.end]);
                    }
                    taken = rows;
                    values.set_aggregate(at, of, &frame)?;
                }
                WindowFunction::Pick {
                    row: pick,
                    frame: bounds,
                    ..
                } => {
                    let rows = frame_rows(bounds, start..end, k, peer_end);
                    if let Some(arg) = arg {
                        let better = |descending| {
                            // A NULL is never compared: only rows with a value are.
                            let nulls_first = false;
                            let order = KeyOrder {
                                descending,
                                nulls_first,
                            };
                            move |row, later| cmp_cell(self.columns, arg, row, later, order).is_lt()
                        };
                        let row = match pick {
                            Pick::First => sorted[rows].first().copied(),
                            Pick::Last => sorted[rows].last().copied(),
                            Pick::Least => extremes.of(arg, sorted, rows, better(false)),
                            Pick::Greatest => extremes.of(arg, sorted, rows, better(true)),
                            Pick::FirstPresent => extremes.of(arg, sorted, rows, |_, _| true),
                            Pick::LastPresent => extremes.of(arg, sorted, rows, |_, _| false),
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
                    match (to, arg, default) {
                        (Some(to), Some(arg), _) => values.copy(at, arg, sorted[to])?,
                        (None, _, Some(default)) => values.copy_default(at, default)?,
                        _ => {}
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

/// Where a partition's sliding frame may yet have its best value, which is its least, its
/// greatest, its first or its last: the places in the window's order of its rows with a value,
/// but those no better than one at a later place, which outlasts them. So each is better than
/// the next, and the first is the best. Each row joins and leaves at most once, so a wide frame
/// costs no more than a narrow one.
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
    /// one, where `better` says whether a row's is better than a later one's. A frame starts and
    /// ends no earlier than the one before it.
    fn of(
        &mut self,
        col: &PlainCol,
        sorted: &[usize],
        places: Range<usize>,
        better: impl Fn(usize, usize) -> bool,
    ) -> Option<usize> {
        for place in self.read.max(places.start)..places.end {
            let row = sorted[place];
            if col.present[row] == 0 {
                continue;
            }
            let outlasts = |&last: &usize| !better(sorted[last], row);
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
        let Some(col) = arg.filter(|col| col.present[row] != 0) else {
            return;
        };
        self.count += 1;
        match &col.data {
            ColData::I64(values) => self.int += i128::from(values[row]),
            ColData::Wide(values) => self.int += values[row],
            ColData::F64(values) => self.float += values[row],
            // Only COUNT takes text ([`Values::of`]).
            ColData::Bytes { .. } | ColData::Picked { .. } => {}
        }
    }

    /// The frame without its first row. `frame` is its rows, all of which [`Self::add`] took.
    fn remove_first(&mut self, arg: Option<&PlainCol>, frame: &[usize]) {
        self.rows -= 1;
        let Some(col) = arg else {
            return;
        };
        let row = frame[0];
        let present = col.present[row] != 0;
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
                        if col.present[at] != 0 {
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
/// row's number, or the row whose text it has ([`ColData::Picked`]), with whether it has one.
enum Values {
    Int(Vec<i64>),
    Wide(Vec<i128>, Vec<u8>),
    Float(Vec<f64>, Vec<u8>),
    Text {
        of: usize,
        default: Option<usize>,
        rows: Vec<u32>,
        present: Vec<u8>,
    },
}

/// A value for which [`Values::of`] made no room. It has no size, so that a check of each row costs
/// it nothing.
struct NoRoom;

impl From<NoRoom> for WcolError {
    #[cold]
    #[inline(never)]
    fn from(_: NoRoom) -> Self {
        "a window's value that its column has no room for".into()
    }
}

impl Values {
    /// Room for `function`'s value at `rows` rows, which `reads` what it needs of them.
    fn of(function: WindowFunction, reads: &Reads<'_>, rows: usize) -> WcolResult<Self> {
        // Whether the column is of integers, whose sum may outgrow `i64`, if it is of numbers.
        let integers = reads.arg.and_then(|arg| match reads.columns[arg].data {
            ColData::I64(_) | ColData::Wide(_) => Some(true),
            ColData::F64(_) => Some(false),
            _ => None,
        });
        Ok(match (function, integers) {
            (
                WindowFunction::Rank { .. }
                | WindowFunction::Ntile { .. }
                | WindowFunction::Aggregate {
                    of: WindowAggregate::CountStar | WindowAggregate::Count(_),
                    ..
                },
                _,
            ) => Self::Int(vec![0; rows]),
            (
                WindowFunction::Shift { .. }
                | WindowFunction::Pick { .. }
                | WindowFunction::Aggregate {
                    of: WindowAggregate::Sum(_),
                    ..
                },
                Some(true),
            ) => Self::Wide(vec![0; rows], vec![0; rows]),
            (WindowFunction::PercentRank | WindowFunction::CumeDist, _) | (_, Some(_)) => {
                Self::Float(vec![0.0; rows], vec![0; rows])
            }
            (WindowFunction::Aggregate { of, .. }, None) => {
                return Err(format!("window {of} of a column that is not a number").into());
            }
            (WindowFunction::Shift { .. } | WindowFunction::Pick { .. }, None) => {
                // A row past the last that a `u32` says would be read as another.
                if rows >= OWN_DEFAULT as usize {
                    return Err("a window of texts over more than 4 billion rows".into());
                }
                Self::Text {
                    of: reads.arg.ok_or("a window that takes values of no column")?,
                    default: reads.default,
                    rows: vec![0; rows],
                    present: vec![0; rows],
                }
            }
        })
    }

    fn set_int(&mut self, at: usize, value: usize) -> Result<(), NoRoom> {
        let Self::Int(values) = self else {
            return Err(NoRoom);
        };
        values[at] = value as i64;
        Ok(())
    }

    fn set_float(&mut self, at: usize, value: f64, present: u8) -> Result<(), NoRoom> {
        let Self::Float(values, presence) = self else {
            return Err(NoRoom);
        };
        (values[at], presence[at]) = (value, present);
        Ok(())
    }

    /// `of` over `frame`'s rows at `at`.
    fn set_aggregate(&mut self, at: usize, of: WindowAggregate, frame: &Sum) -> Result<(), NoRoom> {
        let present = u8::from(frame.count > 0);
        match of {
            WindowAggregate::CountStar => self.set_int(at, frame.rows),
            WindowAggregate::Count(_) => self.set_int(at, frame.count),
            WindowAggregate::Sum(_) => match self {
                Self::Wide(values, presence) => {
                    (values[at], presence[at]) = (frame.int, present);
                    Ok(())
                }
                Self::Int(_) | Self::Float(..) | Self::Text { .. } => {
                    self.set_float(at, frame.float(), present)
                }
            },
            // The aggregate AVG's two divisions, so that the two agree to the last bit.
            WindowAggregate::Avg { scale, .. } => {
                let units = frame.float() / frame.count.max(1) as f64;
                self.set_float(at, units / 10u64.pow(scale.into()) as f64, present)
            }
        }
    }

    /// `column`'s value at `row` at `at`. The column holds what [`Self::of`]'s does: integers,
    /// floats or texts, and is that one if they are texts.
    fn copy(&mut self, at: usize, column: &PlainCol, row: usize) -> Result<(), &'static str> {
        let present = column.present[row];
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
            (
                Self::Text {
                    rows, present: to, ..
                },
                ColData::Bytes { .. } | ColData::Picked { .. },
            ) => (rows[at], to[at]) = (row as u32, present),
            _ => return Err("a window's default is not of its column's type"),
        }
        Ok(())
    }

    /// The value at `at` of `column`, the shift's default, there.
    fn copy_default(&mut self, at: usize, column: &PlainCol) -> Result<(), &'static str> {
        self.copy(at, column, at)?;
        if let Self::Text { rows, .. } = self {
            rows[at] = OWN_DEFAULT;
        }
        Ok(())
    }

    /// The values as column `id`: an integer sum's as `i64` where every one fits.
    fn column(self, id: u32) -> PlainCol {
        let (data, present) = match self {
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
            Self::Text {
                of,
                default,
                rows,
                present,
            } => (ColData::Picked { of, default, rows }, present),
        };
        PlainCol { id, data, present }
    }
}

#[cfg(test)]
mod tests;
