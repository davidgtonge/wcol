//! The rows decoded and not yet applied: of the frame or the block the table is taking.

use core::ops::Range;

use crate::checked::{filled, mul};
use crate::frame::RowsOut;
use crate::table::Batch;
use crate::{ConfigError, Dims, Error};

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
    /// The rows the frame or block has.
    count: usize,
    /// The slice, by its rows' places among them, and the first of them not yet applied.
    slice: Range<usize>,
    next: usize,
}

/// What comes next of a frame's or a block's rows ([`Decoded::next`]).
pub(crate) enum Rows<'a> {
    /// Rows wait: the table is to take them.
    Apply(Waiting<'a>),
    /// None wait, and there are more: the caller is to decode these, by their places in the frame
    /// or block, there.
    Decode(Range<usize>, RowsOut<'a>),
    /// The table has them all.
    Done,
}

/// The rows waiting to be applied.
pub(crate) struct Waiting<'a> {
    key_offsets: &'a [u32],
    hashes: &'a [u64],
    rows: &'a [u64],
    next: &'a mut usize,
}

impl Waiting<'_> {
    /// Them, their keys in `keys` and their held states in `sketches`.
    pub(crate) fn batch<'b>(&'b self, keys: &'b [u8], sketches: &'b [u8]) -> Batch<'b> {
        Batch {
            key_offsets: self.key_offsets,
            keys,
            hashes: self.hashes,
            rows: self.rows,
            sketches,
        }
    }

    /// The table took the first `n` of them.
    pub(crate) fn applied(self, n: usize) {
        *self.next += n;
    }
}

impl Decoded {
    pub(crate) fn new(dims: &Dims) -> Result<Self, ConfigError> {
        Ok(Self {
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            hashes: filled(dims.frame_rows, 0)?,
            rows: filled(mul(dims.frame_rows, dims.row_words)?, 0)?,
            row_words: dims.row_words,
            count: 0,
            slice: 0..0,
            next: 0,
        })
    }

    /// Begin a frame or a block of `count` rows. Every row of the one before is in the table.
    pub(crate) fn begin(&mut self, count: usize) -> Result<(), Error> {
        self.none_waits()?;
        (self.count, self.slice, self.next) = (count, 0..0, 0);
        Ok(())
    }

    /// Whether rows wait to be applied.
    pub(crate) fn waiting(&self) -> bool {
        self.next < self.slice.end
    }

    fn none_waits(&self) -> Result<(), Error> {
        match self.waiting() {
            true => Err(Error::Internal("decoded rows left unapplied")),
            false => Ok(()),
        }
    }

    /// What comes next of the frame's or block's rows: a slice is decoded only once every row of
    /// the one before is applied.
    pub(crate) fn next(&mut self) -> Rows<'_> {
        let rw = self.row_words;
        if self.waiting() {
            let (from, to) = (self.next - self.slice.start, self.slice.len());
            return Rows::Apply(Waiting {
                key_offsets: &self.key_offsets[from..=to],
                hashes: &self.hashes[from..to],
                rows: &self.rows[from * rw..to * rw],
                next: &mut self.next,
            });
        }
        let from = self.slice.end;
        let len = (self.count - from).min(self.hashes.len());
        if len == 0 {
            return Rows::Done;
        }
        (self.slice, self.next) = (from..from + len, from);
        let out = RowsOut {
            key_offsets: &mut self.key_offsets[..=len],
            hashes: &mut self.hashes[..len],
            states: &mut self.rows[..len * rw],
        };
        Rows::Decode(self.slice.clone(), out)
    }

    /// The room for rows, which a fold stages its pairs' in: no rows wait then.
    pub(crate) fn staging(&mut self) -> Result<&mut [u64], Error> {
        self.none_waits()?;
        Ok(&mut self.rows)
    }
}
