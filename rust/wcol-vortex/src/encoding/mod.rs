//! Decoders. Each gives a range of an array's rows, so that a chunk of many rows costs no more
//! than its segment and the rows asked for.
//!
//! An array's type and length are not written in it: whoever holds it says them, as its
//! [`Shape`].

mod bitpacked;
mod float;
mod logical;
mod number;
mod text;

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Range;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;

use crate::damaged;
use crate::proto::{scalar, Message, Scalar};
use crate::segment::{ArrayId, Node, Segment};
use crate::types::PType;

pub(crate) use number::{check_codes, numbers, Out, Value};
pub(crate) use text::{text, Coded, Text};

#[derive(Clone, Copy)]
pub(crate) struct Shape {
    pub len: usize,
    pub nullable: bool,
}

/// Which rows of a range a filter left, by the bits of a mask ([`wcol_data::mask`]), or all.
#[derive(Clone, Copy)]
pub(crate) struct Keep<'a>(pub Option<&'a [u32]>);

impl<'a> Keep<'a> {
    pub const ALL: Self = Self(None);

    pub fn has(self, row: usize) -> bool {
        self.0.is_none_or(|mask| is_set(mask, row))
    }

    /// The kept of `rows` rows, in runs: those between two have at least `gap` dropped. One that
    /// holds dropped rows too costs less than another run.
    pub fn runs(self, rows: usize, gap: usize) -> impl Iterator<Item = Range<usize>> + use<'a> {
        let mut next = 0;
        std::iter::from_fn(move || {
            let start = self.next_kept(next, rows)?;
            let mut end = start;
            while let Some(row) = self.next_kept(end, rows) {
                if row - end >= gap {
                    break;
                }
                end = self.0.map_or(rows, |_| row + 1);
            }
            next = end;
            Some(start..end)
        })
    }

    /// The first row kept from `from` on.
    fn next_kept(self, from: usize, rows: usize) -> Option<usize> {
        let Some(mask) = self.0 else {
            return (from < rows).then_some(from);
        };
        let mut at = from;
        while at < rows {
            let left = mask[at / 32] >> (at % 32);
            if left != 0 {
                return Some(at + left.trailing_zeros() as usize).filter(|&row| row < rows);
            }
            at = (at / 32 + 1) * 32;
        }
        None
    }
}

/// The dictionaries decoded of one segment's arrays, by [`Node::key`].
pub(crate) type Cache<V> = HashMap<usize, V>;

/// What is left of the budget for dictionaries and text. Everything that holds either takes it
/// from here before it grows.
pub(crate) struct Room {
    left: Cell<usize>,
    lacked: Cell<bool>,
}

impl Room {
    pub fn new(bytes: usize) -> Self {
        Self {
            left: Cell::new(bytes),
            lacked: Cell::new(false),
        }
    }

    /// Takes `bytes` for `what`, or refuses it.
    pub fn take(&self, bytes: usize, what: &'static str) -> WcolResult<()> {
        let Some(left) = self.left.get().checked_sub(bytes) else {
            self.lacked.set(true);
            let left = self.left.get();
            let why = format!(
                "Vortex: {what} takes {bytes} bytes, and the scan's memory has {left} left"
            );
            return Err(WcolError::new(ErrorClass::Refused, why));
        };
        self.left.set(left);
        Ok(())
    }

    /// Returns what was taken for something now dropped.
    pub fn give(&self, bytes: usize) {
        self.left.set(self.left.get().saturating_add(bytes));
    }

    /// Whether it refused anything: fewer rows may fit.
    pub fn lacked(&self) -> bool {
        self.lacked.get()
    }
}

/// One segment being decoded.
#[derive(Clone, Copy)]
pub(crate) struct Decoder<'a> {
    segment: &'a Segment,
    ids: &'a [ArrayId],
    pub room: &'a Room,
    /// The searches of run ends or patch indices this decoding is within.
    searches: u8,
    /// In a column of timestamps, how many of its units a second has.
    second: Option<i64>,
}

/// A searched array may itself be patched, and no more: each level multiplies the work.
const MAX_SEARCHES: u8 = 2;

impl<'a> Decoder<'a> {
    pub fn new(segment: &'a Segment, ids: &'a [ArrayId], room: &'a Room) -> Self {
        Self {
            segment,
            ids,
            room,
            searches: 0,
            second: None,
        }
    }

    /// The same of an array of a column of `logical`.
    pub fn of(self, logical: Logical) -> Self {
        let second = match logical {
            Logical::Timestamp { unit, .. } => Some(10_i64.pow(u32::from(unit.digits()))),
            _ => None,
        };
        Self { second, ..self }
    }

    /// Whether this decoding is a step of a search.
    pub fn searching(self) -> bool {
        self.searches > 0
    }

    pub fn root(self) -> WcolResult<Node<'a>> {
        self.segment.root(self.ids)
    }

    pub fn child(self, node: Node<'a>, i: usize) -> WcolResult<Node<'a>> {
        node.child(i, self.ids)
    }

    fn buffer(self, node: Node<'a>, i: usize) -> WcolResult<&'a [u8]> {
        self.segment.buffer(&node, i)
    }

    /// Indices, offsets or codes: a range of an array of `len` unsigned numbers, none NULL.
    fn indices(
        self,
        node: Node<'a>,
        ptype: PType,
        len: usize,
        range: Range<usize>,
    ) -> WcolResult<Vec<u64>> {
        if !ptype.is_unsigned() {
            return Err(damaged("signed indices"));
        }
        let mut out = Out::default();
        let shape = Shape {
            len,
            nullable: false,
        };
        numbers::<u64>(self, node, ptype, shape, range, &mut out, &mut Cache::new())?;
        Ok(out.values)
    }

    /// The first of ascending `numbers`, from the `low`th on, that is not less than `least`, as none
    /// before it is. Looks near `low` first.
    fn partition(self, numbers: Ascending<'a>, low: usize, least: u64) -> WcolResult<usize> {
        if self.searches >= MAX_SEARCHES {
            return Err(damaged("a search within a search within a search"));
        }
        let within = Self {
            searches: self.searches + 1,
            ..self
        };
        let less = |at| WcolResult::Ok(numbers.of(within, at..at + 1)?[0] < least);
        let mut low = low.min(numbers.len);
        let (mut high, mut step) = (low, 1);
        while high < numbers.len && less(high)? {
            low = high + 1;
            high = low.saturating_add(step).min(numbers.len);
            step *= 2;
        }
        while low < high {
            let middle = low + (high - low) / 2;
            if less(middle)? {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    /// Those of `node`'s ascending `numbers` in `range`, and the one after them if there is one:
    /// the first's place, and they.
    fn ascending(
        self,
        node: Node<'a>,
        numbers: Ascending<'a>,
        range: Range<u64>,
    ) -> WcolResult<(usize, Vec<u64>)> {
        let passed = (!self.searching()).then_some(&self.segment.passed);
        let low = passed.map_or(0, |passed| passed.before(node.key(), range.start));
        let first = self.partition(numbers, low, range.start)?;
        let mut held = Vec::new();
        let mut at = first;
        let mut inside = 0;
        while at < numbers.len && inside == held.len() {
            // To the end of a block, which is unpacked whole for one number of it.
            let end = (at + bitpacked::BLOCK - at % bitpacked::BLOCK).min(numbers.len);
            held.extend(numbers.of(self, at..end)?);
            let less = held[inside..].iter().take_while(|&&n| n < range.end);
            inside += less.count();
            if inside as u64 > range.end - range.start {
                return Err(damaged("run ends or patches out of order"));
            }
            at = end;
        }
        held.truncate(inside + 1);
        if let Some(passed) = passed {
            let known = [(range.start, first), (range.end, first + inside)];
            passed.keep(node.key(), known);
        }
        Ok((first, held))
    }

    /// The validity of `range`, if `node` has a validity child at `i`.
    pub fn validity(
        self,
        node: Node<'a>,
        i: usize,
        shape: Shape,
        range: Range<usize>,
    ) -> WcolResult<Option<Vec<u8>>> {
        if !shape.nullable || i >= node.children() {
            return Ok(None);
        }
        let mut out = Out::<u8>::default();
        let bools = Shape {
            nullable: false,
            ..shape
        };
        numbers(
            self,
            self.child(node, i)?,
            PType::U8,
            bools,
            range,
            &mut out,
            &mut Cache::new(),
        )?;
        Ok(Some(out.values))
    }

    /// The rows of `range` of a run-end array: its runs `first..end` that reach them, and how many
    /// of the rows each has.
    fn runs(self, node: Node<'a>, range: Range<usize>) -> WcolResult<(Range<usize>, Vec<usize>)> {
        let metadata = Message(node.metadata);
        let ptype = PType::from_code(metadata.uint(1)?)?;
        let count = usize_of(metadata.uint(2)?)?;
        let offset = metadata.uint(3)?;
        if range.is_empty() {
            return Ok((0..0, Vec::new()));
        }
        let (from, to) = bounds(offset, &range)?;
        let ends = Ascending {
            node: self.child(node, 0)?,
            ptype,
            len: count,
        };
        // A run that ends where the range starts is not in it.
        let (first, ends) = self.ascending(node, ends, from + 1..to)?;
        let mut rows = Vec::with_capacity(ends.len());
        let mut at = from;
        for end in ends {
            let end = end.clamp(at, to);
            rows.push((end - at) as usize);
            at = end;
        }
        if at != to {
            return Err(damaged("run ends short of the rows"));
        }
        Ok((first..first + rows.len(), rows))
    }

    /// The patches of an array of `shape`, described by `metadata`, that fall in `range`: which of
    /// them, and each one's row counted from the range's start. Their indices are `node`'s child
    /// `at`, and their values the next.
    fn patches(
        self,
        node: Node<'a>,
        at: usize,
        metadata: Message<'_>,
        shape: Shape,
        range: Range<usize>,
    ) -> WcolResult<Patches> {
        let len = usize_of(metadata.uint(1)?)?;
        let offset = metadata.uint(2)?;
        let ptype = PType::from_code(metadata.uint(3)?)?;
        let (from, to) = bounds(offset, &range)?;
        let indices = Ascending {
            node: self.child(node, at)?,
            ptype,
            len,
        };
        let (first, mut indices) = self.ascending(node, indices, from..to)?;
        indices.pop_if(|index| *index >= to);
        let end = first + indices.len();
        // None lies past the array's rows.
        if range.end == shape.len && end < len {
            return Err(damaged("patches out of order"));
        }
        let mut rows = Vec::with_capacity(indices.len());
        let mut next = from;
        for index in indices {
            if index < next {
                return Err(damaged("patches out of order"));
            }
            rows.push((index - from) as usize);
            next = index + 1;
        }
        Ok(Patches {
            values: at + 1,
            len,
            which: first..end,
            rows,
        })
    }

    fn scalar(self, bytes: &[u8]) -> WcolResult<Scalar<'_>> {
        scalar(Message(bytes))
    }
}

/// An array of `len` ascending numbers: where runs end, or the rows of patches.
#[derive(Clone, Copy)]
struct Ascending<'a> {
    node: Node<'a>,
    ptype: PType,
    len: usize,
}

impl<'a> Ascending<'a> {
    fn of(self, decoder: Decoder<'a>, range: Range<usize>) -> WcolResult<Vec<u64>> {
        decoder.indices(self.node, self.ptype, self.len, range)
    }
}

/// Where `range`, of an array cut `offset` rows from its own start, starts and ends in that.
fn bounds(offset: u64, range: &Range<usize>) -> WcolResult<(u64, u64)> {
    let bound = |at: usize| offset.checked_add(at as u64);
    bound(range.start)
        .zip(bound(range.end))
        .ok_or_else(|| damaged("an array cut past its rows"))
}

struct Patches {
    /// The child that holds their values.
    values: usize,
    /// All the patches, of which [`Patches::which`] are in the range.
    len: usize,
    which: Range<usize>,
    rows: Vec<usize>,
}

fn usize_of(value: u64) -> WcolResult<usize> {
    usize::try_from(value).map_err(|_| damaged("a length past this machine's"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kept_rows_come_in_runs_with_gaps_of_dropped_ones_between() {
        let ends = |keep: Keep<'_>, rows, gap| -> Vec<(usize, usize)> {
            let runs = keep.runs(rows, gap);
            runs.map(|run| (run.start, run.end)).collect()
        };
        let runs = |mask: &[u32], rows, gap| ends(Keep(Some(mask)), rows, gap);
        assert_eq!(ends(Keep::ALL, 70, 1), [(0, 70)]);
        assert_eq!(Keep::ALL.runs(0, 1).count(), 0);
        assert!(runs(&[0, 0], 64, 1).is_empty());
        let mask = [1 << 3 | 1 << 5 | 1 << 31, 1, 0, 1 << 2];
        assert_eq!(runs(&mask, 100, 1), [(3, 4), (5, 6), (31, 33), (98, 99)]);
        assert_eq!(runs(&mask, 100, 2), [(3, 6), (31, 33), (98, 99)]);
        assert_eq!(runs(&mask, 100, 25), [(3, 6), (31, 33), (98, 99)]);
        assert_eq!(runs(&mask, 100, 26), [(3, 33), (98, 99)]);
        assert_eq!(runs(&mask, 98, 100), [(3, 33)]);
        assert_eq!(runs(&mask, 100, 100), [(3, 99)]);
    }
}
