//! Decoders. Each gives a range of an array's rows, so that a chunk of many rows costs no more
//! than its segment and the rows asked for.
//!
//! An array's type and length are not written in it: whoever holds it says them, as its
//! [`Shape`].

mod bitpacked;
mod number;
mod text;

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Range;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::damaged;
use crate::proto::{scalar, Message, Scalar};
use crate::segment::{ArrayId, Node, Segment};
use crate::types::PType;

pub(crate) use number::{numbers, Out, Value};
pub(crate) use text::{text, Text};

#[derive(Clone, Copy)]
pub(crate) struct Shape {
    pub len: usize,
    pub nullable: bool,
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
        }
    }

    /// Whether this decoding is a step of a search.
    pub fn searching(self) -> bool {
        self.searches > 0
    }

    pub fn root(self) -> WcolResult<Node<'a>> {
        self.segment.root(self.ids)
    }

    fn child(self, node: Node<'a>, i: usize) -> WcolResult<Node<'a>> {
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

    /// The first of `len` ascending numbers that `before` does not hold for.
    fn partition(
        self,
        node: Node<'a>,
        ptype: PType,
        len: usize,
        before: impl Fn(u64) -> bool,
    ) -> WcolResult<usize> {
        if self.searches >= MAX_SEARCHES {
            return Err(damaged("a search within a search within a search"));
        }
        let within = Self {
            searches: self.searches + 1,
            ..self
        };
        let (mut low, mut high) = (0, len);
        while low < high {
            let middle = low + (high - low) / 2;
            if before(within.indices(node, ptype, len, middle..middle + 1)?[0]) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    /// The validity of `range`, if `node` has a validity child at `i`.
    fn validity(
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

    /// The rows of `range` of a run-end array: its runs `first..end` that reach them, and each
    /// row's run among those.
    fn runs(self, node: Node<'a>, range: Range<usize>) -> WcolResult<(Range<usize>, Vec<u64>)> {
        let metadata = Message(node.metadata);
        let ptype = PType::from_code(metadata.uint(1)?)?;
        let count = usize_of(metadata.uint(2)?)?;
        let offset = metadata.uint(3)?;
        if range.is_empty() {
            return Ok((0..0, Vec::new()));
        }
        let ends = self.child(node, 0)?;
        let (from, to) = (
            offset.saturating_add(range.start as u64),
            offset.saturating_add(range.end as u64),
        );
        let first = self.partition(ends, ptype, count, |end| end <= from)?;
        let last = self.partition(ends, ptype, count, |end| end < to)?;
        // Runs hold a row each at least, so no more of them reach a range than it has rows.
        if last >= count || last < first || last - first >= range.len() {
            return Err(damaged("run ends out of order or short of the rows"));
        }
        let ends = self.indices(ends, ptype, count, first..last + 1)?;
        let mut rows = Vec::with_capacity(range.len());
        let mut at = from;
        for (run, end) in ends.into_iter().enumerate() {
            let end = end.min(to);
            while at < end {
                rows.push(run as u64);
                at += 1;
            }
        }
        if at != to {
            return Err(damaged("run ends short of the rows"));
        }
        Ok((first..last + 1, rows))
    }

    /// The patches, described by `metadata`, that fall in `range`: which of them, and each
    /// one's row counted from the range's start. Their indices are `node`'s first child.
    fn patches(
        self,
        node: Node<'a>,
        metadata: Message<'_>,
        range: Range<usize>,
    ) -> WcolResult<Patches> {
        let len = usize_of(metadata.uint(1)?)?;
        let offset = metadata.uint(2)?;
        let ptype = PType::from_code(metadata.uint(3)?)?;
        let indices = self.child(node, 0)?;
        let (from, to) = (
            offset.saturating_add(range.start as u64),
            offset.saturating_add(range.end as u64),
        );
        let first = self.partition(indices, ptype, len, |index| index < from)?;
        let end = self.partition(indices, ptype, len, |index| index < to)?;
        if end < first || end - first > range.len() {
            return Err(damaged("patches out of order"));
        }
        let mut rows = Vec::with_capacity(end - first);
        for index in self.indices(indices, ptype, len, first..end)? {
            if index < from || index >= to {
                return Err(damaged("patches out of order"));
            }
            rows.push((index - from) as usize);
        }
        Ok(Patches {
            len,
            which: first..end,
            rows,
        })
    }

    fn scalar(self, bytes: &[u8]) -> WcolResult<Scalar<'_>> {
        scalar(Message(bytes))
    }
}

struct Patches {
    /// All the patches, of which [`Patches::which`] are in the range.
    len: usize,
    which: Range<usize>,
    rows: Vec<usize>,
}

fn usize_of(value: u64) -> WcolResult<usize> {
    usize::try_from(value).map_err(|_| damaged("a length past this machine's"))
}
