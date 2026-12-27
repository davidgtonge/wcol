//! Merging a batch of partials into the columns, a column at a time ([`Columns::merge`]).

use core::ops::Range;
use core::slice::ChunksExact;

use super::layout::{width_of, Layout, Op};
use super::values::{each, value_at, Store, Value, Values};
use super::{Columns, Widen};
use crate::agg::{self, Agg, AggError};
use crate::arena::{self, Arena};

/// What a batch's merge applied: every row, or the rows before the first that needs `Stop`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Merged {
    All,
    Stopped(usize, Stop),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    Widen(Widen),
    /// The row's sketches need more of the arena than is left.
    Sketches,
}

/// Why a column stopped adding at a row: its total, which does not fit the column, or none
/// when it overflows `i128`.
struct Halt(usize, Option<i128>);

/// Partials laid out as rows of `rw` words, an aggregate's state at its words in each.
#[derive(Clone, Copy)]
struct Partials<'a> {
    words: &'a [u64],
    rw: usize,
}

impl<'a> Partials<'a> {
    /// Rows `rows`, each its `rw` words: a column's loop walks them beside their groups' ids,
    /// with no index to compute or check.
    fn rows(self, rows: Range<usize>) -> ChunksExact<'a, u64> {
        self.words[rows.start * self.rw..rows.end * self.rw].chunks_exact(self.rw)
    }

    /// Row `i`'s words from `w` on, where `agg`'s state starts.
    fn state(&self, i: usize, w: usize, agg: Agg) -> &[u64] {
        &self.words[i * self.rw + w..][..agg.words()]
    }
}

/// Add row `i`'s addend from word `w` ([`Value::addend`]) of `p` into its group `ids[i]`, for
/// each `i`, in row order, stopping before the first whose total `T` does not hold. The first
/// `fresh` rows each start a group of their own, `ids[0] + i`, still empty: its total is the
/// addend, set without reading the group or adding.
fn add_rows<T: Value>(
    col: &mut [T],
    ids: &[u32],
    fresh: usize,
    p: Partials,
    w: usize,
) -> Result<(), Halt> {
    // A loop not needed is not set up: a rebuild's small blocks merge a few rows at a time.
    if let Some(&first) = ids.first().filter(|_| fresh > 0) {
        let new = col[first as usize..][..fresh].iter_mut();
        for (i, (at, row)) in new.zip(p.rows(0..fresh)).enumerate() {
            let v = T::addend(row, w);
            *at = T::fit(v).ok_or(Halt(i, Some(v)))?;
        }
    }
    if fresh == ids.len() {
        return Ok(());
    }
    let rest = ids[fresh..].iter().zip(p.rows(fresh..ids.len()));
    for (i, (&id, row)) in (fresh..).zip(rest) {
        let at = &mut col[id as usize];
        let total = at
            .get()
            .checked_add(T::addend(row, w))
            .ok_or(Halt(i, None))?;
        *at = T::fit(total).ok_or(Halt(i, Some(total)))?;
    }
    Ok(())
}

/// Take back what [`add_rows`] added of these rows, the last first, so every state passes back
/// through values it held.
fn take_back_rows<T: Value>(col: &mut [T], ids: &[u32], rows: ChunksExact<u64>, w: usize) {
    for (&id, row) in ids.iter().zip(rows).rev() {
        let at = &mut col[id as usize];
        *at = T::fit(at.get() - T::addend(row, w)).expect("a value the state held before");
    }
}

/// The first of `rows` with a value at `w`, that `col`'s type does not hold, and that value.
fn first_unfit<T: Value>(_col: &[T], rows: ChunksExact<u64>, w: usize) -> Option<(usize, i128)> {
    let values = rows.map(|row| (row[w] != 0).then(|| value_at(row, w)));
    let mut unfit = values.enumerate().filter_map(|(i, v)| Some((i, v?)));
    unfit.find(|&(_, v)| T::fit(v).is_none())
}

/// Each of `rows`' values at `w`, where present, into its group's least (`MIN`) or greatest:
/// [`first_unfit`] found none that `T` does not hold.
fn extreme_rows<T: Value, const MIN: bool>(
    col: &mut [T],
    ids: &[u32],
    rows: ChunksExact<u64>,
    w: usize,
) {
    for (&id, row) in ids.iter().zip(rows).filter(|(_, row)| row[w] != 0) {
        let v = T::fit(value_at(row, w)).expect("checked to fit");
        let at = &mut col[id as usize];
        *at = if MIN { (*at).min(v) } else { (*at).max(v) };
    }
}

impl Columns {
    /// Merge partial row `i` of `partials`, rows as [`agg::spans`] lays them out, into group
    /// `ids[i]`, for each `i`; their sketches are in `sketches`, the groups' in `arena`. Stops
    /// at the first row a column cannot take at its width, or whose sketches do not fit
    /// `arena`, every column then holding exactly the rows before it. The first `fresh` rows
    /// each start a group of their own, `ids[0] + i`, whose states are empty
    /// ([`Columns::extend`]): their counts and sums are set, not added.
    ///
    /// `Unproven` when aggregates sharing a count do not count alike, nothing applied; and
    /// `Overflow` when a row's count or sum would pass the widest, the rows before it applied
    /// and it and later rows not. Both are terminal.
    pub(crate) fn merge(
        &mut self,
        ids: &[u32],
        fresh: usize,
        partials: &[u64],
        arena: &mut Arena,
        sketches: &[u8],
    ) -> Result<Merged, AggError> {
        let (layout, stores) = (&self.layout, &mut self.stores);
        let p = Partials {
            words: partials,
            rw: layout.row_words(),
        };
        check_shared(layout, p, ids.len())?;
        let (mut end, mut stop, mut overflow) = (ids.len(), None, false);
        // A MIN or MAX holds one of its values, so whether each fits is known before any
        // column changes.
        for (c, store) in stores.iter().enumerate() {
            let (op, w) = (layout.ops[c], layout.feeds[c]);
            let Store::Values(v) = store else { continue };
            if !op.extreme() {
                continue;
            }
            if let Some((i, need)) = each!(v, v => first_unfit(v, p.rows(0..end), w)) {
                let to = width_of(op, need).ok_or(AggError::Overflow)?;
                (end, stop) = (i, Some(Stop::Widen(Widen { column: c, to })));
            }
        }
        // Counts and sums add up: each column takes what it can, and the columns before it
        // give back the rows past where it stopped.
        for c in 0..stores.len() {
            let (op, w) = (layout.ops[c], layout.feeds[c]);
            let Store::Values(v) = &mut stores[c] else {
                continue;
            };
            if !op.adds() {
                continue;
            }
            let (applying, fresh) = (&ids[..end], fresh.min(end));
            if let Err(Halt(i, total)) = each!(v, v => add_rows(v, applying, fresh, p, w)) {
                take_back(layout, &mut stores[..c], ids, p, i..end);
                let to = total.and_then(|need| width_of(op, need));
                overflow = to.is_none();
                stop = to.map(|to| Stop::Widen(Widen { column: c, to }));
                end = i;
            }
        }
        let applied = merge_words(layout, stores, &ids[..end], p, arena, sketches)?;
        if applied < end {
            take_back(layout, stores, ids, p, applied..end);
            (end, stop, overflow) = (applied, Some(Stop::Sketches), false);
        }
        for (c, store) in stores.iter_mut().enumerate() {
            let (op, w) = (layout.ops[c], layout.feeds[c]);
            let Store::Values(v) = store else { continue };
            let rows = p.rows(0..end);
            match op {
                Op::Min => each!(v, v => extreme_rows::<_, true>(v, ids, rows, w)),
                Op::Max => each!(v, v => extreme_rows::<_, false>(v, ids, rows, w)),
                // Applied above.
                Op::Count | Op::Sum | Op::Words(_) => {}
            }
        }
        Ok(match (overflow, stop) {
            (true, _) => return Err(AggError::Overflow),
            (false, None) => Merged::All,
            (false, Some(stop)) => Merged::Stopped(end, stop),
        })
    }
}

/// `Unproven` unless every aggregate sharing a count counts each of `n` rows as the first does.
fn check_shared(layout: &Layout, p: Partials, n: usize) -> Result<(), AggError> {
    let Some((&first, rest)) = layout.shared.split_first() else {
        return Ok(());
    };
    let at = &layout.at;
    let alike = |a: usize| p.rows(0..n).all(|row| row[at[a]] == row[at[first]]);
    rest.iter()
        .all(|&a| alike(a))
        .then_some(())
        .ok_or(AggError::Unproven)
}

/// Give back `rows` from every adding column of `stores`, the columns from the first.
fn take_back(layout: &Layout, stores: &mut [Store], ids: &[u32], p: Partials, rows: Range<usize>) {
    for (c, store) in stores.iter_mut().enumerate() {
        let (op, w) = (layout.ops[c], layout.feeds[c]);
        let Store::Values(v) = store else { continue };
        if op.adds() {
            let (ids, rows) = (&ids[rows.clone()], p.rows(rows.clone()));
            each!(v, v => take_back_rows(v, ids, rows, w));
        }
    }
}

/// Merge the float and held states of `ids`' rows, a row at a time, as [`agg::merge_row`]
/// merges a row: how many rows, fewer than all when the next row's held states need more of
/// `arena` than is left. `Mismatch` for such a state's column of another kind.
fn merge_words(
    layout: &Layout,
    stores: &mut [Store],
    ids: &[u32],
    p: Partials,
    arena: &mut Arena,
    sketches: &[u8],
) -> Result<usize, AggError> {
    let words = || {
        let ops = layout.ops.iter().zip(&layout.feeds).enumerate();
        ops.filter_map(|(c, (&op, &w))| match op {
            Op::Words(agg) => Some((c, agg, w)),
            _ => None,
        })
    };
    if words().next().is_none() {
        return Ok(ids.len());
    }
    for (i, &id) in ids.iter().enumerate() {
        let mut growth = 0;
        for (c, agg, w) in words() {
            let Store::Words(d) = &stores[c] else {
                return Err(AggError::Mismatch);
            };
            let s = p.state(i, w, agg);
            let d = &d[layout.ops[c].at(id as usize)];
            agg::check(agg, d, s)?;
            growth += agg::held_growth(agg, d, arena, s, sketches);
        }
        if growth > arena::room(arena) {
            return Ok(i);
        }
        for (c, agg, w) in words() {
            let Store::Words(d) = &mut stores[c] else {
                return Err(AggError::Mismatch);
            };
            let s = p.state(i, w, agg);
            let d = &mut d[layout.ops[c].at(id as usize)];
            match agg.held() {
                Some(_) => agg::apply_held(agg, d, arena, s, sketches),
                None => agg::apply(agg, d, s),
            }
        }
    }
    Ok(ids.len())
}
