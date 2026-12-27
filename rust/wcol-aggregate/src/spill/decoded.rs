//! The rows decoded and not yet applied: of the frame or the block the table is taking. Here, so
//! that of the crate only a rebuild reaches the calls [`Decoded::next`] is made of.

use core::ops::Range;

use crate::checked::{filled, mul};
use crate::frame::RowsOut;
use crate::state::Dims;
use crate::table::Batch;
use crate::{ConfigError, Error};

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

/// The rows waiting to be applied ([`Decoded::next`]).
pub(crate) struct Waiting<'a>(&'a mut Decoded);

impl Waiting<'_> {
    /// Them, their keys in `keys` and their held states in `sketches`.
    pub(crate) fn batch<'b>(&'b self, keys: &'b [u8], sketches: &'b [u8]) -> Batch<'b> {
        self.0.batch(keys, sketches)
    }

    /// The table took the first `n` of them.
    pub(crate) fn applied(self, n: usize) {
        self.0.applied(n);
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

    /// The frame's or block's rows waiting to be applied, or `None` once the table has them all.
    /// When none waits, `decode` first puts the next slice, by its rows' places among them, in
    /// the room it is given: nothing else is given that room, so no slice goes over rows that
    /// wait.
    pub(crate) fn next(
        &mut self,
        decode: impl FnOnce(Range<usize>, RowsOut),
    ) -> Option<Waiting<'_>> {
        if !self.waiting() {
            if self.end() == self.count {
                return None;
            }
            let (rows, out) = self.slice();
            decode(rows, out);
        }
        Some(Waiting(self))
    }

    /// The room for rows, which a fold stages its pairs' in: no rows wait then.
    pub(crate) fn staging(&mut self) -> Result<&mut [u64], Error> {
        self.none_waits()?;
        Ok(&mut self.rows)
    }

    /// Its next rows, as many as a slice holds: which, and where the caller is to put them.
    fn slice(&mut self) -> (Range<usize>, RowsOut<'_>) {
        let from = self.slice.end;
        let len = (self.count - from).min(self.hashes.len());
        (self.slice, self.next) = (from..from + len, from);
        let out = RowsOut {
            key_offsets: &mut self.key_offsets[..=len],
            hashes: &mut self.hashes[..len],
            states: &mut self.rows[..len * self.row_words],
        };
        (from..from + len, out)
    }
}

/// [`Decoded::next`] in parts, for the loop of [`super::rebuild`] alone, which says why.
impl Decoded {
    /// The rows of the block decoded so far.
    pub(super) fn end(&self) -> usize {
        self.slice.end
    }

    /// Take the block's next rows, as [`Decoded::next`]'s `decode` is given them: an error while
    /// rows wait.
    pub(super) fn take(&mut self) -> Result<(Range<usize>, RowsOut<'_>), Error> {
        self.none_waits()?;
        Ok(self.slice())
    }

    /// The rows waiting, their keys in `keys` and their held states in `sketches`.
    pub(super) fn batch<'a>(&'a self, keys: &'a [u8], sketches: &'a [u8]) -> Batch<'a> {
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
    pub(super) fn applied(&mut self, n: usize) {
        self.next += n;
    }
}
