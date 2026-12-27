//! A combine's least first key parts, when only its smallest groups by key are wanted: the rows
//! past them are dropped before they are keyed.

use std::mem::size_of;

use wcol_data::WcolColumn;

use super::words;

/// The `n` least distinct values of a combine's first key part among the rows it kept, in
/// order, when only its `n` smallest groups by key are wanted ([`Combine::smallest`]).
///
/// A group among the `n` smallest has fewer than `n` groups below it, so fewer than `n`
/// distinct first key parts below its own. Every scan's `n`-th least value is therefore at
/// least that group's first key part, from its first `n` values to its end, and a row whose
/// first key part is greater, or NULL (last, ascending), is of no group that can be output:
/// dropping it leaves every such group's rows, and its aggregates, whole.
#[derive(Debug)]
pub(crate) struct Least {
    n: usize,
    values: Vec<i64>,
}

/// What a combine wanting only its `n` smallest groups holds for their least first key parts,
/// allocated once ([`Least`]): a scan's floor counts it.
pub fn least_bytes(n: u64) -> usize {
    usize::try_from(n)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<i64>())
}

impl Least {
    pub(super) fn new(n: u64) -> Self {
        let n = usize::try_from(n).unwrap_or(usize::MAX).max(1);
        Self {
            n,
            values: Vec::with_capacity(n),
        }
    }

    /// The `n`-th least value: no later row past it is wanted. `None` until `n` are known.
    pub(crate) fn bound(&self) -> Option<i64> {
        (self.values.len() == self.n).then(|| self.values[self.n - 1])
    }

    fn offer(&mut self, value: i64) {
        if self.bound().is_some_and(|bound| value >= bound) {
            return;
        }
        if let Err(at) = self.values.binary_search(&value) {
            self.values.truncate(self.n - 1);
            self.values.insert(at, value);
        }
    }

    /// Offer the first key part of each of `rows` rows of `column` that `kept` keeps, then
    /// clear the kept bits of the rows past the bound: whether any row is still kept.
    pub(super) fn keep(&mut self, column: &WcolColumn<'_>, kept: &mut [u32], rows: usize) -> bool {
        for row in kept_rows(kept, rows) {
            if let Some(value) = int_at(column, row) {
                self.offer(value);
            }
        }
        let Some(bound) = self.bound() else {
            return true;
        };
        let mut any = false;
        for (w, mask) in words(0..rows) {
            let mut bits = kept[w] & mask;
            while bits != 0 {
                let bit = bits.trailing_zeros();
                bits &= bits - 1;
                if int_at(column, w * 32 + bit as usize).is_none_or(|value| value > bound) {
                    kept[w] &= !(1 << bit);
                }
            }
            any |= kept[w] & mask != 0;
        }
        any
    }
}

/// The rows of `0..rows` that `kept` keeps.
fn kept_rows(kept: &[u32], rows: usize) -> impl Iterator<Item = usize> + '_ {
    words(0..rows).flat_map(move |(w, mask)| {
        let mut bits = kept[w] & mask;
        std::iter::from_fn(move || {
            let bit = (bits != 0).then(|| bits.trailing_zeros() as usize)?;
            bits &= bits - 1;
            Some(w * 32 + bit)
        })
    })
}

/// Row `row`'s integer, `None` when it is NULL or the column holds no integers.
fn int_at(column: &WcolColumn<'_>, row: usize) -> Option<i64> {
    match column {
        WcolColumn::I64 {
            values, present, ..
        } => (present[row] != 0).then(|| values.get(row)),
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => (present[row] != 0)
            .then(|| dictionary.as_entries().int(ids[row] as usize))
            .flatten(),
        _ => None,
    }
}
