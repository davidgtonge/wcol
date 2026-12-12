//! A group's states as a run holds them: each column's value at the run's width for it,
//! little-endian, and a float state or sketch as its two words. A count shared by several
//! aggregates is written once. A MIN or MAX state that has seen no values is written as 0, which
//! every width holds. A run's block holds them a column at a time ([`Columns::gather`]); a group's
//! states end to end, as [`Layout::put_state`] and [`Layout::get_state`] take them, are what a
//! block holds of one group ([`crate::run`]).
//!
//! A run's header describes its columns, each by its kind and width ([`Layout::describe`]), and
//! a merge reads a run only at widths these columns take ([`Layout::described`]). A merge's own
//! run is written at widths that hold any group it can make ([`Layout::merged`]), as each run
//! holds a key at most once.

use super::{width, width_of, Columns, Layout, Op, Place, Widths};
use crate::agg::{self, MAX_COUNT};
use crate::bytes::le_u64;

impl Op {
    /// A header's byte for a column of this kind.
    pub(super) fn code(self) -> u8 {
        match self {
            Op::Count => 1,
            Op::Sum => 2,
            Op::Min => 3,
            Op::Max => 4,
            Op::Words(agg) => 8 + agg as u8,
        }
    }

    /// Whether a column of this kind takes values `bytes` wide.
    fn takes(self, bytes: usize) -> bool {
        match self {
            Op::Count => matches!(bytes, 1 | 2 | 4 | 8),
            Op::Sum | Op::Min | Op::Max => matches!(bytes, 1 | 2 | 4 | 8 | 16),
            Op::Words(_) => bytes == 16,
        }
    }

    /// The least and greatest values a column of this kind holds `bytes` wide.
    fn range(self, bytes: usize) -> (i128, i128) {
        match (self, bytes) {
            (Op::Count, 8) => (0, i128::from(MAX_COUNT)),
            (Op::Count, _) => (0, (1 << (8 * bytes)) - 1),
            (_, 16) => (i128::MIN, i128::MAX),
            _ => (-(1 << (8 * bytes - 1)), (1 << (8 * bytes - 1)) - 1),
        }
    }
}

impl Layout {
    pub(crate) fn columns(&self) -> usize {
        self.ops.len()
    }

    /// The widths that hold any merge of groups from runs at `inputs`, each run's widths end
    /// to end, in `out`: for a count or sum, the sum of the most each run's width holds; for a
    /// MIN or MAX, the widest run's.
    pub(crate) fn merged(&self, inputs: &[u8], out: &mut [u8]) {
        let runs = || inputs.chunks_exact(self.ops.len());
        for (c, &op) in self.ops.iter().enumerate() {
            let widest = width(op, Widths::Widest);
            let each = runs().map(|w| usize::from(w[c]));
            out[c] = match op {
                Op::Count | Op::Sum => {
                    let (lo, hi) = each.map(|w| op.range(w)).fold((0i128, 0i128), |sum, r| {
                        (sum.0.saturating_add(r.0), sum.1.saturating_add(r.1))
                    });
                    let need = width_of(op, lo).zip(width_of(op, hi));
                    need.map_or(widest, |(lo, hi)| lo.max(hi))
                }
                Op::Min | Op::Max | Op::Words(_) => each.max().unwrap_or(widest),
            } as u8;
        }
    }

    /// Each column's kind and width at `widths`, as a run's header records them: two bytes a
    /// column, in `out`.
    pub(crate) fn describe(&self, widths: &[u8], out: &mut [u8]) {
        for ((pair, &op), &w) in out.chunks_exact_mut(2).zip(&self.ops).zip(widths) {
            pair.copy_from_slice(&[op.code(), w]);
        }
    }

    /// The widths `description` gives, in `out`, when it describes these columns at widths
    /// they take; else false.
    pub(crate) fn described(&self, description: &[u8], out: &mut [u8]) -> bool {
        let pairs = description.chunks_exact(2);
        if pairs.len() != self.ops.len() {
            return false;
        }
        for ((pair, &op), w) in pairs.zip(&self.ops).zip(out.iter_mut()) {
            if pair[0] != op.code() || !op.takes(usize::from(pair[1])) {
                return false;
            }
            *w = pair[1];
        }
        true
    }

    /// Bytes a group's states take at `widths`.
    pub(crate) fn state_len(widths: &[u8]) -> usize {
        widths.iter().map(|&w| usize::from(w)).sum()
    }

    /// `row`'s states at `widths`, in the first [`Layout::state_len`] bytes of `out`; false
    /// when a value does not fit its column's width.
    pub(crate) fn put_state(&self, widths: &[u8], row: &[u64], out: &mut [u8]) -> bool {
        let mut at = 0;
        for ((&op, &w), &word) in self.ops.iter().zip(widths).zip(&self.feeds) {
            let w = usize::from(w);
            let into = &mut out[at..at + w];
            at += w;
            let value = match op {
                Op::Words(_) => {
                    into[..8].copy_from_slice(&row[word].to_le_bytes());
                    into[8..].copy_from_slice(&row[word + 1].to_le_bytes());
                    continue;
                }
                Op::Count => i128::from(row[word]),
                // A value column's word is its aggregate's count's: none counted, none seen.
                _ if row[word] == 0 => 0,
                _ => agg::int_at(&row[word..]),
            };
            if width_of(op, value).is_none_or(|need| need > w) {
                return false;
            }
            into.copy_from_slice(&value.to_le_bytes()[..w]);
        }
        true
    }

    /// The states `bytes` holds at `widths`, into `row` as a row holds them.
    pub(crate) fn get_state(&self, widths: &[u8], bytes: &[u8], row: &mut [u64]) {
        let shared = self.shared.first().map(|&a| match self.places[a] {
            Place::Count(c) | Place::Int { count: c, .. } | Place::Words(c) => c,
        });
        let mut at = 0;
        for (c, (&op, &w)) in self.ops.iter().zip(widths).enumerate() {
            let w = usize::from(w);
            let from = &bytes[at..at + w];
            at += w;
            let word = self.feeds[c];
            match op {
                Op::Words(_) => {
                    row[word] = le_u64(from, 0);
                    row[word + 1] = le_u64(from, 8);
                }
                Op::Count if shared == Some(c) => {
                    for &a in &self.shared {
                        row[self.at[a]] = read(from, false) as u64;
                    }
                }
                Op::Count => row[word] = read(from, false) as u64,
                Op::Sum | Op::Min | Op::Max => agg::set_int(&mut row[word..], read(from, true)),
            }
        }
    }
}

impl Columns {
    /// Each column's width, in `out`.
    pub(crate) fn widths(&self, out: &mut [u8]) {
        for (w, store) in out.iter_mut().zip(&self.stores) {
            *w = store.width() as u8;
        }
    }
}

/// The value `bytes` holds, little-endian, sign-extended when `signed`.
fn read(bytes: &[u8], signed: bool) -> i128 {
    let negative = signed && bytes.last().is_some_and(|&b| b & 0x80 != 0);
    let mut all = [if negative { 0xff } else { 0 }; 16];
    all[..bytes.len()].copy_from_slice(bytes);
    i128::from_le_bytes(all)
}
