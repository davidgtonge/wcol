//! A group's states as a spill segment holds them: each column's value at the segment's width
//! for it, little-endian, and a float state or sketch as its two words. A count shared by
//! several aggregates is written once. A MIN or MAX state that has seen no values is written as
//! 0, which every width holds. A segment's block holds them a column at a time
//! ([`Columns::gather`]), and a rebuild reads them back a column at a time
//! ([`Layout::get_column`]) over a block's groups ([`crate::run`]).
//!
//! A segment's header describes its columns, each by its kind and width
//! ([`Layout::describe`]), and a rebuild reads a segment only at widths these columns take
//! ([`Layout::described`]): the table's widths when it spilled.

#[cfg(test)]
use super::width_of;
use super::{Columns, Layout, Op, Place};
use crate::agg;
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
}

impl Layout {
    pub(crate) fn columns(&self) -> usize {
        self.ops.len()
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
    /// when a value does not fit its column's width. What [`Columns::gather`] writes of a
    /// group, a column at a time.
    #[cfg(test)]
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

    /// The states `bytes` holds at `widths`, into `row` as a row holds them: one group's
    /// columns, each read as [`Layout::get_column`] reads a block's.
    #[cfg(test)]
    pub(crate) fn get_state(&self, widths: &[u8], bytes: &[u8], row: &mut [u64]) {
        let mut at = 0;
        for (c, &w) in widths.iter().enumerate() {
            let w = usize::from(w);
            self.get_column(c, w, &bytes[at..at + w], row, row.len());
            at += w;
        }
    }

    /// Column `c`'s values, each `w` bytes, of consecutive groups, into their rows in `rows`,
    /// `row_words` words each: a column at a time, so that a block's groups are read where they
    /// lie, each value at a width the loop knows.
    pub(crate) fn get_column(
        &self,
        c: usize,
        w: usize,
        values: &[u8],
        rows: &mut [u64],
        row_words: usize,
    ) {
        let word = self.feeds[c];
        let rows = rows.chunks_exact_mut(row_words);
        match self.ops[c] {
            Op::Words(_) => {
                for (v, row) in values.chunks_exact(16).zip(rows) {
                    row[word] = le_u64(v, 0);
                    row[word + 1] = le_u64(v, 8);
                }
            }
            Op::Count if self.shared_column() == Some(c) => {
                each(values, w, false, rows, |v, row| {
                    for &a in &self.shared {
                        row[self.at[a]] = v as u64;
                    }
                })
            }
            Op::Count => each(values, w, false, rows, |v, row| row[word] = v as u64),
            Op::Sum | Op::Min | Op::Max => each(values, w, true, rows, |v, row| {
                agg::set_int(&mut row[word..], v)
            }),
        }
    }

    /// The column of the count several aggregates share, if they do.
    fn shared_column(&self) -> Option<usize> {
        self.shared.first().map(|&a| match self.places[a] {
            Place::Count(c) | Place::Int { count: c, .. } | Place::Words(c) => c,
        })
    }
}

/// Each of `values`, `w` bytes little-endian, sign-extended when `signed`, with its row.
fn each<'r>(
    values: &[u8],
    w: usize,
    signed: bool,
    rows: impl Iterator<Item = &'r mut [u64]>,
    put: impl FnMut(i128, &mut [u64]),
) {
    match w {
        1 => each_of::<1>(values, signed, rows, put),
        2 => each_of::<2>(values, signed, rows, put),
        4 => each_of::<4>(values, signed, rows, put),
        8 => each_of::<8>(values, signed, rows, put),
        _ => each_of::<16>(values, signed, rows, put),
    }
}

fn each_of<'r, const W: usize>(
    values: &[u8],
    signed: bool,
    rows: impl Iterator<Item = &'r mut [u64]>,
    mut put: impl FnMut(i128, &mut [u64]),
) {
    for (v, row) in values.chunks_exact(W).zip(rows) {
        let negative = signed && v[W - 1] & 0x80 != 0;
        let mut all = [if negative { 0xff } else { 0 }; 16];
        all[..W].copy_from_slice(v);
        put(i128::from_le_bytes(all), row);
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
