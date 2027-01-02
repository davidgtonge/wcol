//! A batch's kept rows by group, as runs of each group's rows.

use core::ops::Range;

/// A group and a run of its rows, as the inputs number them ([`Runs`]).
pub(crate) type Run = (usize, Range<usize>);

/// A batch's kept rows by group, as a scan keys them: run `k` is group `groups[k]`'s rows from
/// batch row `heads[k]` up to the next run's head, the last's up to `end`, and of them those
/// `kept`. The inputs' row `i` is batch row `start + i`, and no row before the first head is
/// kept. A run folds in registers and writes its group's state once; a filtered one costs its
/// kept rows, found by their bits, not every row.
#[derive(Clone, Copy, Debug)]
pub struct Runs<'a> {
    pub groups: &'a [u32],
    pub heads: &'a [u32],
    pub kept: Kept<'a>,
    pub start: usize,
    pub end: usize,
}

/// Which of a batch's rows are kept.
#[derive(Clone, Copy, Debug)]
pub enum Kept<'a> {
    All,
    /// Batch row `r`, when bit `r % 32` of word `r / 32` is set.
    Bits(&'a [u32]),
    /// The inputs' rows in `rows`, all of `from..to`: a head, and a run's rows, are places in
    /// `rows` ([`super::Listing`]).
    Listed {
        rows: &'a [u32],
        from: usize,
        to: usize,
    },
}

impl<'a> Runs<'a> {
    /// The inputs' rows.
    pub(crate) fn len(&self) -> usize {
        self.end - self.start
    }

    /// Each run's group and rows.
    pub(crate) fn each(self) -> impl Iterator<Item = Run> + 'a {
        let ends = self
            .heads
            .iter()
            .skip(1)
            .map(|&h| h as usize)
            .chain([self.end]);
        let rows = self.heads.iter().zip(ends);
        let rows = rows.map(move |(&h, end)| h as usize - self.start..end - self.start);
        self.groups.iter().map(|&g| g as usize).zip(rows)
    }

    /// The runs of the first `n` rows: a run they end within ends there.
    pub(crate) fn upto(self, n: usize) -> Self {
        let end = self.start + n;
        let k = self.heads.partition_point(|&h| (h as usize) < end);
        Self {
            groups: &self.groups[..k],
            heads: &self.heads[..k],
            end,
            ..self
        }
    }

    /// The runs, `n` at a time. A chunk whose rows are all kept, as an unfiltered scan's are,
    /// drops its bits: its runs are counted by their lengths and read in order, for a popcount
    /// of its words rather than one a run.
    pub(crate) fn chunks(self, n: usize) -> impl Iterator<Item = Self> + 'a {
        (0..self.groups.len()).step_by(n).map(move |a| {
            let b = self.groups.len().min(a + n);
            let end = self.heads.get(b).map_or(self.end, |&h| h as usize);
            let rows = self.heads[a] as usize - self.start..end - self.start;
            let kept = match self.kept_count(rows.clone()) == rows.len() as u64 {
                true => Kept::All,
                false => self.kept,
            };
            Self {
                groups: &self.groups[a..b],
                heads: &self.heads[a..b],
                kept,
                end,
                ..self
            }
        })
    }

    /// How many of `rows` are kept: a popcount a word.
    #[inline]
    pub(crate) fn kept_count(&self, rows: Range<usize>) -> u64 {
        let kept = match self.kept {
            Kept::Bits(kept) if !rows.is_empty() => kept,
            _ => return rows.len() as u64,
        };
        let (first, last) = (self.start + rows.start, self.start + rows.end - 1);
        let (low, high) = (u32::MAX << (first & 31), u32::MAX >> (31 - (last & 31)));
        let n = match (first >> 5, last >> 5) {
            (a, b) if a == b => (kept[a] & low & high).count_ones(),
            (a, b) => {
                let middle: u32 = kept[a + 1..b].iter().map(|w| w.count_ones()).sum();
                (kept[a] & low).count_ones() + middle + (kept[b] & high).count_ones()
            }
        };
        u64::from(n)
    }

    /// Whether `rows` are all kept, so read in order without a bit a row: with no bits, or
    /// sixteen or more whose bits are all set. Fewer are walked by their bits unchecked, as
    /// `update::all_present` leaves them: a filtered scan of many groups has runs of a
    /// row or two, and counting each one's bits cost more than walking them.
    pub(super) fn all_kept(&self, rows: Range<usize>) -> bool {
        match self.kept {
            Kept::All => true,
            Kept::Bits(_) => rows.len() >= 16 && self.kept_count(rows.clone()) == rows.len() as u64,
            Kept::Listed { .. } => false,
        }
    }

    /// The kept rows of `rows`, in order, a set bit at a time.
    pub(crate) fn kept_rows(self, rows: Range<usize>) -> impl Iterator<Item = usize> + 'a {
        let start = self.start;
        let mut bits = match self.kept {
            Kept::Bits(kept) => KeptRows::new(kept, start + rows.start..start + rows.end),
            Kept::All | Kept::Listed { .. } => KeptRows::new(&[], 0..0),
        };
        let mut all = rows;
        core::iter::from_fn(move || match self.kept {
            Kept::All => all.next(),
            Kept::Bits(kept) => bits.next(kept).map(|row| row - start),
            Kept::Listed { rows, .. } => all.next().map(|at| rows[at] as usize),
        })
    }
}

/// The kept rows of a range, in order, by their selection bits: a pass over them costs what
/// the kept rows do, not every row. Each word is read when reached, so the bits need not stay
/// borrowed between rows.
#[derive(Clone)]
pub struct KeptRows {
    word: usize,
    bits: u32,
    end: usize,
}

impl KeptRows {
    pub fn new(kept: &[u32], rows: Range<usize>) -> Self {
        let word = rows.start >> 5;
        let bits = match rows.is_empty() {
            true => 0,
            false => kept[word] & (u32::MAX << (rows.start & 31)),
        };
        Self {
            word,
            bits,
            end: rows.end,
        }
    }

    pub fn next(&mut self, kept: &[u32]) -> Option<usize> {
        while self.bits == 0 {
            self.word += 1;
            if self.word << 5 >= self.end {
                return None;
            }
            self.bits = kept[self.word];
        }
        let row = (self.word << 5) + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        (row < self.end).then_some(row)
    }
}
