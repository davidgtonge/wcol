//! A table's aggregate states as columns: each aggregate's count, an integer SUM, MIN or MAX's
//! value, and a float or held state as the two words a row holds it in. Every group's value of
//! a column is at that column's one width. An integer column of a reducer's table opens at one
//! byte and widens, on its own, to the narrowest width that holds what it must take: widths
//! belong to columns, not to groups. Integer aggregates the plan proves count exactly
//! COUNT(*)'s rows share one count column ([`crate::schema::Proofs::counts_rows`]).
//!
//! A batch of partials merges a column at a time, each column's loop compiled for its width, so
//! a row pays no width check and no kernel exists for a combination of widths. A batch stops at
//! the first row some column cannot take at its width, every column then holding exactly the
//! rows before it ([`Merged::Stopped`]): the caller widens that column, or spills, and resumes
//! at that row, so each row applies once. A scan's combiner keeps its columns at their widest
//! and updates them from raw inputs ([`Columns::update`]).
//!
//! An integer state that has seen no values holds its operation's identity: 0 for a count or a
//! sum, and the width's greatest or least value for a MIN or MAX. So no column reads another to
//! know whether a state is empty, except a MIN or MAX column as it widens. A state is read out
//! as a row holds it ([`Columns::row`]): empty, every word zero, when its count is 0.

use core::ops::Range;

use crate::agg::{Agg, MAX_COUNT};
use crate::bytes::le_u64;
use crate::table::States;
use crate::{regrow, vec_with, ConfigError};

mod layout;
mod merge;
mod segment;
mod update;
mod values;

pub(crate) use layout::Layout;
pub use layout::Widths;
use layout::{width, width_of, Op, Place};
pub(crate) use merge::{Merged, Stop};
use values::{each, Store, Value, Values};

/// A column that must widen to `to` bytes a group before the row a batch stopped at can apply:
/// the narrowest width that holds what it adds up to there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Widen {
    pub column: usize,
    pub to: usize,
}

/// Where [`Columns::put_rows`] puts states: rows of words, or a frame's bytes, which hold each
/// word little-endian.
pub(crate) trait Words {
    fn set(&mut self, at: usize, word: u64);
    fn get(&self, at: usize) -> u64;
}

impl Words for [u64] {
    #[inline]
    fn set(&mut self, at: usize, word: u64) {
        self[at] = word;
    }

    #[inline]
    fn get(&self, at: usize) -> u64 {
        self[at]
    }
}

impl Words for [u8] {
    #[inline]
    fn set(&mut self, at: usize, word: u64) {
        self[8 * at..8 * at + 8].copy_from_slice(&word.to_le_bytes());
    }

    #[inline]
    fn get(&self, at: usize) -> u64 {
        le_u64(self, 8 * at)
    }
}

pub(crate) struct Columns {
    layout: Layout,
    stores: Vec<Store>,
}

impl Columns {
    /// Columns of `layout` at `widths`, with room for `groups`.
    pub(crate) fn new(layout: &Layout, groups: usize, widths: Widths) -> Result<Self, ConfigError> {
        let store = |op: Op| match op {
            Op::Words(_) => Ok(Store::Words(vec_with(
                (groups.checked_mul(op.words())).ok_or(ConfigError::TooLarge)?,
            )?)),
            _ => Ok(Store::Values(Values::new(op, width(op, widths), groups)?)),
        };
        let mut stores = vec_with(layout.ops.len())?;
        for &op in &layout.ops {
            stores.push(store(op)?);
        }
        Ok(Self {
            layout: layout.clone(),
            stores,
        })
    }

    /// Free every column's values, keeping its width.
    pub(crate) fn release(&mut self) {
        for store in &mut self.stores {
            *store = match store {
                Store::Values(v) => Store::Values(v.emptied()),
                Store::Words(_) => Store::Words(Vec::new()),
            };
        }
    }

    /// Bytes a group of column `c` takes now.
    pub(crate) fn width(&self, c: usize) -> usize {
        self.stores[c].width(self.layout.ops[c])
    }

    fn each_width(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.stores.len()).map(|c| self.width(c))
    }

    /// Bytes a group's states take at the columns' widths now.
    pub(crate) fn group_bytes(&self) -> usize {
        self.each_width().sum()
    }

    /// Bytes a group of the widest column takes now.
    pub(crate) fn largest(&self) -> usize {
        self.each_width().max().unwrap_or(0)
    }

    /// Bytes the columns allocated.
    pub(crate) fn allocated(&self) -> usize {
        self.stores.iter().map(Store::allocated).sum()
    }

    /// How many columns hold the states.
    #[cfg(test)]
    pub(crate) fn columns(&self) -> usize {
        self.stores.len()
    }

    /// Bytes column `c` allocated: what widening it holds beside its new values.
    pub(crate) fn column_bytes(&self, c: usize) -> usize {
        self.stores[c].allocated()
    }

    /// Bytes a group takes once `w` widens its column.
    pub(crate) fn widened_bytes(&self, w: Widen) -> usize {
        self.group_bytes() - self.width(w.column) + w.to
    }

    /// Give the groups up to `len` empty states: each integer column its identity, words zero.
    pub(crate) fn extend(&mut self, len: usize) {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => v.resize(len, Value::identity(op))),
                Store::Words(w) => w.resize(op.words() * len, 0),
            }
        }
    }

    /// Empty groups `ids`' states, as [`Columns::extend`] gives a new group's: what a group
    /// folded from pairs starts from ([`crate::table::fold_pairs`]).
    pub(crate) fn empty(&mut self, ids: Range<usize>) {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => v[ids.clone()].fill(Value::identity(op))),
                Store::Words(w) => w[op.words() * ids.start..op.words() * ids.end].fill(0),
            }
        }
    }

    /// The first column too narrow for what the first `n` rows, (group, value) pairs, may add
    /// up to in a group they fold into, and that much: the count of an aggregate `distinct`
    /// names, a COUNT(DISTINCT), counts at most every pair once; any other count or sum adds at
    /// most all of their values' magnitudes. A MIN or MAX takes one of its values, which fit.
    /// Past a count's widest, its widest, so that only a sum that does overflow fails the fold.
    pub(crate) fn fold_widen(&self, n: usize, distinct: impl Fn(usize) -> bool) -> Option<Widen> {
        let layout = &self.layout;
        let counts_distinct = |c: usize| {
            let mut places = layout.places.iter().enumerate();
            places.any(|(a, &place)| place == Place::Count(c) && distinct(a))
        };
        for (c, store) in self.stores.iter().enumerate() {
            let (op, Store::Values(v)) = (layout.ops[c], store) else {
                continue;
            };
            if !op.adds() {
                continue;
            }
            let need = match counts_distinct(c) {
                true => n as i128,
                false => {
                    each!(v, v => v[..n].iter().fold(0i128, |sum, x| sum.saturating_add(x.get().abs())))
                }
            };
            let need = match op {
                Op::Count => need.min(i128::from(MAX_COUNT)),
                _ => need,
            };
            if let Some(to) = width_of(op, need).filter(|&to| to > v.width()) {
                return Some(Widen { column: c, to });
            }
        }
        None
    }

    pub(crate) fn truncate(&mut self, len: usize) {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => v.truncate(len)),
                Store::Words(w) => w.truncate(op.words() * len),
            }
        }
    }

    /// Room for `groups`, a column at a time.
    pub(crate) fn reserve(&mut self, groups: usize) -> Result<(), ConfigError> {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => regrow(v, groups)?),
                Store::Words(w) => {
                    let words = groups.checked_mul(op.words());
                    regrow(w, words.ok_or(ConfigError::TooLarge)?)?
                }
            }
        }
        Ok(())
    }

    /// Move group `ids[k]` to `k`, for each `k`; `ids` increase, so a group is read before it
    /// is written over. The caller truncates.
    pub(crate) fn retain(&mut self, ids: &[u32]) {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => {
                    for (kept, &id) in ids.iter().enumerate() {
                        v[kept] = v[id as usize];
                    }
                }),
                Store::Words(w) => {
                    for (kept, &id) in ids.iter().enumerate() {
                        w.copy_within(op.at(id as usize), op.words() * kept);
                    }
                }
            }
        }
    }

    /// Group `id`'s states as a row of [`crate::agg::spans`] holds them: an empty one all zeros.
    pub(crate) fn row(&self, id: usize, out: &mut [u64]) {
        // Ids are below `u32::MAX` ([`crate::table::bytes_for`]).
        self.put_rows(core::iter::once(id as u32), (self.starts(), 0), out);
    }

    /// Each aggregate's first word in a row.
    pub(crate) fn starts(&self) -> &[usize] {
        &self.layout.at
    }

    /// Groups `ids`' states into `out`, a row of `rw` words each: aggregate `a`'s words from
    /// word `at[a]` of it, as [`Columns::row`] reads them. Words of no aggregate are left as
    /// they are. A column at a time, so each column's width is matched once and its loop does no
    /// more than copy.
    pub(crate) fn put_rows<W: Words + ?Sized>(
        &self,
        ids: impl Iterator<Item = u32> + Clone,
        (at, rw): (&[usize], usize),
        out: &mut W,
    ) {
        let s = &self.stores;
        for (&place, &w) in self.layout.places.iter().zip(at) {
            let (count, value) = match place {
                Place::Count(c) => (c, None),
                Place::Int { count, value } => (count, Some(value)),
                Place::Words(c) => {
                    let Store::Words(words) = &s[c] else { continue };
                    let op = self.layout.ops[c];
                    for (k, id) in ids.clone().enumerate() {
                        for (i, &word) in words[op.at(id as usize)].iter().enumerate() {
                            out.set(k * rw + w + i, word);
                        }
                    }
                    continue;
                }
            };
            if let Store::Values(v) = &s[count] {
                each!(v, v => for (k, id) in ids.clone().enumerate() {
                    out.set(k * rw + w, v[id as usize].get() as u64);
                });
            }
            // A state with no values is all zeros: its count, just put, says which.
            if let Some(Store::Values(v)) = value.map(|c| &s[c]) {
                each!(v, v => for (k, id) in ids.clone().enumerate() {
                    let at = k * rw + w;
                    let x = match out.get(at) {
                        0 => 0,
                        _ => v[id as usize].get(),
                    };
                    // Its low word, then its high, as [`agg::set_int`] lays them.
                    out.set(at + 1, x as u64);
                    out.set(at + 2, (x >> 64) as u64);
                });
            }
        }
    }

    /// Column `c`'s values of groups `ids`, at its width, little-endian and end to end in `out`:
    /// a run block's region of the column ([`crate::run`]). An empty MIN or MAX state goes as
    /// 0, as the tests' reference `Layout::put_state` writes it.
    pub(crate) fn gather(&self, c: usize, ids: &[u32], out: &mut [u8]) {
        let count = match self.layout.ops[c] {
            Op::Min | Op::Max => self.layout.places.iter().find_map(|&place| match place {
                Place::Int { count, value } if value == c => Some(&self.stores[count]),
                _ => None,
            }),
            _ => None,
        };
        match (&self.stores[c], count) {
            (Store::Values(v), None) => each!(v, v => gather(v, ids, out)),
            (Store::Values(v), Some(count)) => each!(v, v => gather_seen(v, count, ids, out)),
            (Store::Words(w), _) => {
                let op = self.layout.ops[c];
                for (to, &id) in out.chunks_exact_mut(8 * op.words()).zip(ids) {
                    for (to, word) in to.chunks_exact_mut(8).zip(&w[op.at(id as usize)]) {
                        to.copy_from_slice(&word.to_le_bytes());
                    }
                }
            }
        }
    }

    /// The first `n` groups' counts in the state whose words start at `word`, in id order, each
    /// with its id: the column's width is matched once, not once a group. `word` starts an
    /// aggregate's state, as a rank's does ([`crate::Config::limit`]); any other is a bug.
    pub(crate) fn each_count(&self, word: usize, n: usize, mut f: impl FnMut(usize, u64)) {
        let (counts, op) = self.counts(word);
        match counts {
            Store::Values(v) => each!(v, v => {
                for (id, x) in v[..n].iter().enumerate() {
                    f(id, x.get() as u64);
                }
            }),
            Store::Words(w) => {
                for (id, x) in w[..op.words() * n].chunks_exact(op.words()).enumerate() {
                    f(id, x[0]);
                }
            }
        }
    }

    /// The first `n` groups' count, or integer SUM, MIN or MAX's value, in the state whose words
    /// start at `word`, in id order, each with its id, as [`Columns::each_count`] has counts. One
    /// of no values holds its operation's identity.
    pub(crate) fn each_int(&self, word: usize, n: usize, mut f: impl FnMut(usize, i128)) {
        let values = match self.place(word) {
            Place::Count(c) | Place::Int { value: c, .. } => &self.stores[c],
            Place::Words(_) => unreachable!("a float or held state has no integer"),
        };
        match values {
            Store::Values(v) => each!(v, v => {
                for (id, x) in v[..n].iter().enumerate() {
                    f(id, x.get());
                }
            }),
            Store::Words(_) => unreachable!("an integer's column holds values"),
        }
    }

    /// The column holding the counts of the state whose words start at `word`, and its kind.
    fn counts(&self, word: usize) -> (&Store, Op) {
        let (Place::Count(c) | Place::Int { count: c, .. } | Place::Words(c)) = self.place(word);
        (&self.stores[c], self.layout.ops[c])
    }

    /// Where the state whose words start at `word` is.
    fn place(&self, word: usize) -> Place {
        let a = self.layout.at.iter().position(|&w| w == word);
        self.layout.places[a.expect("a word that starts an aggregate's state")]
    }

    /// Words a row of these states takes.
    pub(crate) fn row_words(&self) -> usize {
        self.layout.row_words()
    }

    /// Widen column `w.column` to `w.to`, with room for `groups`. A MIN or MAX's empty states,
    /// those whose count is 0, take the new identity.
    /// The old values are held beside the new while they are copied; a column of no groups
    /// frees its old room first.
    pub(crate) fn widen(&mut self, w: Widen, groups: usize) -> Result<(), ConfigError> {
        let (c, op) = (w.column, self.layout.ops[w.column]);
        if let Store::Values(old) = &mut self.stores[c] {
            if each!(&*old, v => v.is_empty()) {
                *old = old.emptied();
            }
        }
        let count = self.layout.places.iter().find_map(|&place| match place {
            Place::Int { count, value } if value == c => Some(count),
            _ => None,
        });
        let Store::Values(old) = &self.stores[c] else {
            return Err(ConfigError::TooLarge);
        };
        let empty = |i| count.is_some_and(|n| self.stores[n].int(i) == 0);
        let wider = old.widened(op, w.to, groups, empty)?;
        self.stores[c] = Store::Values(wider);
        Ok(())
    }

    /// Live bytes of `len` groups' states, by the kind of aggregate each column is: a shared
    /// count is the first sharing aggregate's.
    pub(crate) fn kinds(&self, len: u64) -> States {
        let (layout, mut states) = (&self.layout, States::default());
        for (a, (&agg, &place)) in layout.aggs.iter().zip(&layout.places).enumerate() {
            let count = |c| layout.feeds_count(a).then_some(c);
            let columns = match place {
                Place::Count(c) => [count(c), None],
                Place::Int { count: c, value } => [count(c), Some(value)],
                Place::Words(c) => [Some(c), None],
            };
            let kind = match agg {
                Agg::Count => &mut states.count,
                Agg::SumInt => &mut states.sum_int,
                Agg::SumFloat | Agg::Codeviation => &mut states.sum_float,
                Agg::MinInt | Agg::MaxInt => &mut states.min_max_int,
                Agg::MinFloat | Agg::MaxFloat => &mut states.min_max_float,
                Agg::Sketch => &mut states.sketch,
                Agg::MinText | Agg::MaxText => &mut states.min_max_text,
            };
            *kind += len
                * columns
                    .iter()
                    .flatten()
                    .map(|&c| self.width(c) as u64)
                    .sum::<u64>();
        }
        states
    }
}

/// The values of groups `ids`, little-endian and end to end in `out`.
fn gather<T: Value>(v: &[T], ids: &[u32], out: &mut [u8]) {
    for (to, &id) in out.chunks_exact_mut(size_of::<T>()).zip(ids) {
        v[id as usize].put_le(to);
    }
}

/// As [`gather`], but 0 for each group `count` says has seen no values.
fn gather_seen<T: Value>(v: &[T], count: &Store, ids: &[u32], out: &mut [u8]) {
    for (to, &id) in out.chunks_exact_mut(size_of::<T>()).zip(ids) {
        let value = match count.int(id as usize) {
            0 => T::ZERO,
            _ => v[id as usize],
        };
        value.put_le(to);
    }
}

#[cfg(test)]
mod tests;
