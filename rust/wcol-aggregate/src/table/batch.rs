//! What a table takes: a batch of rows and their keys, and how much of one it consumed.

use crate::columns::Widen;

/// Rows and their keys: row `i`'s key is `keys[key_offsets[i]..key_offsets[i + 1]]`, and its
/// states are `row_words` words at `i * row_words` in `rows`, their sketches in `sketches`.
/// Offsets index `keys` as given, so a range of a larger batch is a batch without rebasing.
/// The decoder builds batches of the table's row width with non-decreasing offsets; [`upsert`]
/// relies on that and only checks the width in debug builds.
///
/// [`upsert`]: super::upsert
#[derive(Clone, Copy)]
pub struct Batch<'a> {
    pub key_offsets: &'a [u32],
    pub keys: &'a [u8],
    /// Each key's hash ([`crate::key::Fold`]).
    pub hashes: &'a [u64],
    pub rows: &'a [u64],
    pub sketches: &'a [u8],
}

impl<'a> Batch<'a> {
    pub fn len(&self) -> usize {
        self.key_offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn key(&self, i: usize) -> &'a [u8] {
        &self.keys[self.key_offsets[i] as usize..self.key_offsets[i + 1] as usize]
    }

    pub(crate) fn keys(&self) -> KeyBatch<'a> {
        KeyBatch {
            offsets: self.key_offsets,
            bytes: self.keys,
            hashes: self.hashes,
        }
    }
}

/// A batch's keys as the table stores them, each with its hash: key `i` is
/// `bytes[offsets[i]..offsets[i + 1]]`, as in a [`Batch`], whose offsets do not decrease.
#[derive(Clone, Copy)]
pub(crate) struct KeyBatch<'a> {
    pub offsets: &'a [u32],
    pub bytes: &'a [u8],
    pub hashes: &'a [u64],
}

impl<'a> KeyBatch<'a> {
    /// The bytes of the first `n` keys, end to end.
    pub(super) fn span(&self, n: usize) -> &'a [u8] {
        &self.bytes[self.offsets[0] as usize..self.offsets[n] as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Consumed {
    All,
    /// The table is full: this many leading rows were applied, and the next one needs a new
    /// group that does not fit, for want of the [`Part`], or its sketches need more arena than
    /// is left. Nothing from it or any later row was applied.
    Full(usize, Part),
    /// This many leading rows were applied, and the next one needs a column wider than it is
    /// ([`widen`]). Nothing from it or any later row was applied.
    ///
    /// [`widen`]: super::widen
    Narrow(usize, Widen),
}

/// What a full table ran out of. Each grows on its own ([`grow`]).
///
/// [`grow`]: super::grow
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    /// Groups: their key offsets, rows, hashes and index.
    Groups,
    /// The key arena.
    Keys,
    /// The sketch arena.
    Sketches,
}
