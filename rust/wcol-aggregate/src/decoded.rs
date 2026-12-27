//! The rows decoded and not yet applied: of the frame or the block the table is taking.

use core::ops::Range;

use crate::checked::{filled, mul};
use crate::frame::RowsOut;
use crate::table::Batch;
use crate::{ConfigError, Dims};

/// A slice of a frame's or a spilled block's rows, copied out of it a slice at a time, their keys
/// and held states left where they lie. The rows wait here while the table grows or spills to
/// take the next; a frame's and a partition's never wait at once, as every frame is applied
/// before the first rebuild.
pub(crate) struct Decoded {
    /// Room for a slice's rows, laid out as a [`Batch`].
    key_offsets: Box<[u32]>,
    hashes: Box<[u64]>,
    rows: Box<[u64]>,
    row_words: usize,
    /// The slice, by its rows' places in the frame or block, and the first of them not yet
    /// applied.
    slice: Range<usize>,
    next: usize,
}

impl Decoded {
    pub(crate) fn new(dims: &Dims) -> Result<Self, ConfigError> {
        Ok(Self {
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            hashes: filled(dims.frame_rows, 0)?,
            rows: filled(mul(dims.frame_rows, dims.row_words)?, 0)?,
            row_words: dims.row_words,
            slice: 0..0,
            next: 0,
        })
    }

    /// Begin a frame or a block, once every row of the one before is applied.
    pub(crate) fn begin(&mut self) {
        debug_assert!(!self.waiting(), "rows left unapplied");
        (self.slice, self.next) = (0..0, 0);
    }

    /// Whether rows wait to be applied.
    pub(crate) fn waiting(&self) -> bool {
        self.next < self.slice.end
    }

    /// The rows of the frame or block decoded so far.
    pub(crate) fn end(&self) -> usize {
        self.slice.end
    }

    /// Take its next rows, of `n` it has, as many as a slice holds: which, and where the caller
    /// is to put them.
    pub(crate) fn take(&mut self, n: usize) -> (Range<usize>, RowsOut<'_>) {
        let from = self.slice.end;
        let len = (n - from).min(self.hashes.len());
        (self.slice, self.next) = (from..from + len, from);
        let out = RowsOut {
            key_offsets: &mut self.key_offsets[..=len],
            hashes: &mut self.hashes[..len],
            states: &mut self.rows[..len * self.row_words],
        };
        (from..from + len, out)
    }

    /// The rows waiting, their keys in `keys` and their held states in `sketches`.
    pub(crate) fn batch<'a>(&'a self, keys: &'a [u8], sketches: &'a [u8]) -> Batch<'a> {
        let (from, to) = (self.next - self.slice.start, self.slice.len());
        let rw = self.row_words;
        Batch {
            key_offsets: &self.key_offsets[from..=to],
            keys,
            hashes: &self.hashes[from..to],
            rows: &self.rows[from * rw..to * rw],
            sketches,
        }
    }

    /// The table took the next `n` rows waiting.
    pub(crate) fn applied(&mut self, n: usize) {
        self.next += n;
    }

    /// The room for rows, which a fold stages its pairs' in: no rows wait then.
    pub(crate) fn staging(&mut self) -> &mut [u64] {
        debug_assert!(!self.waiting(), "a fold over rows left unapplied");
        &mut self.rows
    }
}
