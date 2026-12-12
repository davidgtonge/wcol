//! Spill runs: a header, then blocks of groups laid out by column.
//!
//! A run opens with a header: its keys' framing, each state column's kind and width
//! ([`crate::columns::Layout::describe`]), and a check of those. Blocks follow it to the run's
//! end. A block is a head of [`HEAD`] bytes, then its payload, regions end to end:
//!
//! - the keys: each [`Key::Fixed`] key's bytes, or the end of each varying key in the varying
//!   bytes, a little-endian `u32`;
//! - each state column, every group's value at the run's width for it, little-endian;
//! - when groups carry sketches, the end of each group's sketches in the varying bytes;
//! - the varying bytes: group by group, its varying key's bytes, then its sketches' encodings
//!   in aggregate order (the empty sketch for an empty state).
//!
//! A group's varying bytes start where the group before's end, the first's at 0. Every
//! region's start follows from the group count and the widths, so a reader takes a block as it
//! lies: a key, a column's value or a group's sketches is a slice of it. A group never
//! straddles two blocks. Only keys are ever compared, so the byte order of the framing is free.
//!
//! The head: a check of the rest of the block, the group count, the payload's length and its
//! encoding (raw, the only one), each a little-endian `u32` but the encoding's byte. [`next`]
//! gives a block only once it checks and its varying bytes are framed as a run's are, so that
//! taking its groups cannot fail. The checks catch bytes changed in storage and a header read with another
//! layout's widths; they guard against accidental corruption, not deliberate tampering.
//!
//! A writer lays a block out for a number of groups ([`Fill`]), puts groups in it, a column's
//! values at a time or a group at a time, and [`finish`]es it, which closes the room left by
//! groups it did not put.
//!
//! A run is read through one buffer per merge input, which holds the header and a longest
//! block. [`next`] says what the buffer's unread bytes start with: a whole block, the start of
//! one whose rest is still in the run, nothing more, or something no run holds. [`refill`]
//! moves a block cut off at the buffer's end to its start before the next read.

use core::ops::Range;

use crate::bytes::{le_u32, le_u64};
use crate::sketch;

/// How a run frames its keys: each the same length, or each its own, at most `max` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    Fixed(usize),
    Varies { max: usize },
}

impl Key {
    /// Bytes a key takes in a block's keys region.
    fn slot(self) -> usize {
        match self {
            Key::Fixed(len) => len,
            Key::Varies { .. } => 4,
        }
    }

    /// Bytes a key of `len` bytes adds to a block's varying bytes.
    fn varying(self, len: usize) -> usize {
        match self {
            Key::Fixed(_) => 0,
            Key::Varies { .. } => len,
        }
    }

    /// The header's word for this framing.
    fn word(self) -> u32 {
        match self {
            // Keys are at most a frame payload long, so their length fits a `u32`.
            Key::Fixed(len) => len as u32,
            Key::Varies { .. } => u32::MAX,
        }
    }
}

/// What a run's groups hold: keys framed as `key`, `state` bytes of states and `sketches`
/// sketches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    pub key: Key,
    pub state: usize,
    pub sketches: usize,
}

impl Shape {
    /// Bytes a group takes in a block's regions, its varying bytes aside.
    pub fn fixed(self) -> usize {
        self.key.slot() + self.state + self.ends()
    }

    /// Whether groups have varying bytes: keys that vary, or sketches.
    pub fn varies(self) -> bool {
        matches!(self.key, Key::Varies { .. }) || self.sketches > 0
    }

    /// Bytes a group's sketches' end takes: none without sketches.
    fn ends(self) -> usize {
        4 * usize::from(self.sketches > 0)
    }
}

/// Bytes of a block's head.
pub const HEAD: usize = 13;
/// The only encoding: the payload as laid out.
const RAW: u8 = 0;

/// The varying bytes of a group whose key is `key` bytes and sketches `sketch_bytes`.
pub fn varying(shape: Shape, key: usize, sketch_bytes: usize) -> usize {
    shape.key.varying(key) + sketch_bytes
}

/// The bytes of a block of one group whose key is `key` bytes and sketches `sketch_bytes`; for
/// the longest of each, the least room a block needs.
pub fn block_len(shape: Shape, key: usize, sketch_bytes: usize) -> usize {
    HEAD + shape.fixed() + varying(shape, key, sketch_bytes)
}

/// Where a block laid out for `cap` groups has its regions, from its start.
#[derive(Clone, Copy)]
struct At {
    keys: usize,
    columns: usize,
    ends: usize,
    var: usize,
}

fn at(shape: Shape, cap: usize) -> At {
    let columns = HEAD + cap * shape.key.slot();
    let ends = columns + cap * shape.state;
    At {
        keys: HEAD,
        columns,
        ends,
        var: ends + cap * shape.ends(),
    }
}

/// A whole block, checked: `n` groups in `len` bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Block {
    pub n: usize,
    pub len: usize,
}

/// Where group `i`'s key lies in the block `b` of `n` groups.
pub fn key(b: &[u8], shape: Shape, n: usize, i: usize) -> Range<usize> {
    let a = at(shape, n);
    match shape.key {
        Key::Fixed(len) => a.keys + i * len..a.keys + (i + 1) * len,
        Key::Varies { .. } => a.var + start(b, shape, a, i)..a.var + end(b, a.keys, i),
    }
}

/// Where group `i`'s sketches lie in the block `b` of `n` groups: empty without sketches.
pub fn sketches(b: &[u8], shape: Shape, n: usize, i: usize) -> Range<usize> {
    let a = at(shape, n);
    if shape.sketches == 0 {
        return a.var..a.var;
    }
    let from = match shape.key {
        Key::Fixed(_) => start(b, shape, a, i),
        Key::Varies { .. } => end(b, a.keys, i),
    };
    a.var + from..a.var + end(b, a.ends, i)
}

/// Group `i`'s states in the block `b` of `n` groups, at `widths` end to end, in `out`.
pub fn state(b: &[u8], shape: Shape, widths: &[u8], n: usize, i: usize, out: &mut [u8]) {
    let (mut from, mut to) = (at(shape, n).columns, 0);
    for &w in widths {
        let w = usize::from(w);
        out[to..to + w].copy_from_slice(&b[from + i * w..][..w]);
        (from, to) = (from + n * w, to + w);
    }
}

/// The end of group `i`'s part of the varying bytes, from the ends at `ends`.
fn end(b: &[u8], ends: usize, i: usize) -> usize {
    le_u32(b, ends + 4 * i) as usize
}

/// Where group `i`'s varying bytes start: where the group before's end.
fn start(b: &[u8], shape: Shape, a: At, i: usize) -> usize {
    match (i, shape.sketches) {
        (0, _) => 0,
        (_, 0) => end(b, a.keys, i - 1),
        _ => end(b, a.ends, i - 1),
    }
}

/// What a buffer's unread bytes start with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// A whole block.
    Block(Block),
    /// The start of a block whose rest is still in the run, or nothing yet.
    Refill,
    /// Nothing, and the run has nothing more.
    Exhausted,
    /// A block longer than `room`, a payload whose check does not match, varying bytes not
    /// framed as a run's, or a block the run ends partway through.
    Corrupt,
}

/// What `unread` starts with: `more` when its run has bytes not yet read, `room` the most bytes
/// a block takes.
pub fn next(unread: &[u8], more: bool, shape: Shape, room: usize) -> Next {
    let Some(head) = unread.get(..HEAD) else {
        return match (more, unread.is_empty()) {
            (true, _) => Next::Refill,
            (false, true) => Next::Exhausted,
            (false, false) => Next::Corrupt,
        };
    };
    let (n, payload) = (le_u32(head, 4) as usize, le_u32(head, 8) as usize);
    if n == 0 || head[12] != RAW || payload > room.saturating_sub(HEAD) {
        return Next::Corrupt;
    }
    let Some(b) = unread.get(..HEAD + payload) else {
        return match more {
            true => Next::Refill,
            false => Next::Corrupt,
        };
    };
    match check(&b[4..]) == le_u32(head, 0) && framed(b, shape, n) {
        true => Next::Block(Block { n, len: b.len() }),
        false => Next::Corrupt,
    }
}

/// Whether the block `b` of `n` groups has room for their regions, and varying bytes that are
/// its groups' keys, each no longer than any group's, and sketches, end to end.
fn framed(b: &[u8], shape: Shape, n: usize) -> bool {
    let var = n
        .checked_mul(shape.fixed())
        .and_then(|fixed| fixed.checked_add(HEAD))
        .filter(|&var| var <= b.len());
    let Some(var) = var else {
        return false;
    };
    let (a, bytes, mut done) = (at(shape, n), &b[var..], 0);
    if !shape.varies() {
        return bytes.is_empty();
    }
    for i in 0..n {
        if let Key::Varies { max } = shape.key {
            let key = end(b, a.keys, i);
            if key < done || key - done > max || key > bytes.len() {
                return false;
            }
            done = key;
        }
        if shape.sketches > 0 {
            let to = end(b, a.ends, i);
            if to < done || to > bytes.len() || !sketches_framed(&bytes[done..to], shape.sketches) {
                return false;
            }
            done = to;
        }
    }
    done == bytes.len()
}

/// Whether `bytes` are `count` sketches' encodings end to end.
fn sketches_framed(bytes: &[u8], count: usize) -> bool {
    let mut at = 0;
    for _ in 0..count {
        let len = bytes
            .get(at..at + sketch::HEAD)
            .and_then(sketch::framed_len);
        match len {
            Some(len) => at += len,
            None => return false,
        }
    }
    at == bytes.len()
}

/// A block being written: laid out for `cap` groups, `n` of them put, their varying bytes `var`
/// long. `average` is what the last block's groups' varying bytes averaged, for laying out the
/// next ([`cap`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fill {
    pub cap: usize,
    pub n: usize,
    pub var: usize,
    pub average: usize,
}

impl Fill {
    /// Laid out for `cap` groups, none put yet.
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            ..Self::default()
        }
    }

    /// Whether a group with `var` varying bytes fits after those put, in `room` bytes.
    pub fn fits(self, shape: Shape, room: usize, var: usize) -> bool {
        self.n < self.cap && at(shape, self.cap).var + self.var + var <= room
    }

    /// The next block's, once this one is written.
    pub fn after(self) -> Self {
        Self {
            average: self.var / self.n.max(1),
            ..Self::default()
        }
    }
}

/// The groups to lay a block of `room` bytes out for, its groups' varying bytes `average` long:
/// every group fits until its varying bytes run out, and at least the first, whose varying
/// bytes are `first`, a block holding a longest group.
pub fn cap(shape: Shape, room: usize, first: usize, average: usize) -> usize {
    let (fixed, room) = (shape.fixed().max(1), room - HEAD);
    let all = room / (fixed + average);
    let with_first = (room - first) / fixed;
    all.min(with_first).max(1)
}

/// Put the next group of `fill`, `key` with its states `state` at `widths` end to end and its
/// sketches `sketches`, in `block`.
pub fn put<'a>(
    block: &mut [u8],
    shape: Shape,
    widths: &[u8],
    fill: &mut Fill,
    key: &[u8],
    state: &[u8],
    sketches: impl Iterator<Item = &'a [u8]>,
) {
    let (mut from, mut to) = (0, at(shape, fill.cap).columns);
    for &w in widths {
        let w = usize::from(w);
        block[to + fill.n * w..][..w].copy_from_slice(&state[from..from + w]);
        (from, to) = (from + w, to + fill.cap * w);
    }
    put_key(block, shape, fill, key, sketches);
}

/// Put the next group of `fill`'s key and sketches in `block`, its states being put a column at
/// a time ([`column_mut`]).
pub fn put_key<'a>(
    block: &mut [u8],
    shape: Shape,
    fill: &mut Fill,
    key: &[u8],
    sketches: impl Iterator<Item = &'a [u8]>,
) {
    let (a, i) = (at(shape, fill.cap), fill.n);
    let mut var = |bytes: &[u8], end: &mut usize| {
        block[a.var + *end..][..bytes.len()].copy_from_slice(bytes);
        *end += bytes.len();
    };
    let mut end = fill.var;
    let key_end = match shape.key {
        Key::Fixed(_) => None,
        Key::Varies { .. } => {
            var(key, &mut end);
            Some(end)
        }
    };
    if shape.sketches > 0 {
        sketches.for_each(|sketch| var(sketch, &mut end));
        block[a.ends + 4 * i..][..4].copy_from_slice(&(end as u32).to_le_bytes());
    }
    match key_end {
        None => block[a.keys + i * key.len()..][..key.len()].copy_from_slice(key),
        Some(key_end) => {
            block[a.keys + 4 * i..][..4].copy_from_slice(&(key_end as u32).to_le_bytes());
        }
    }
    (fill.n, fill.var) = (i + 1, end);
}

/// Column `c`'s region of a block laid out for `cap` groups: room for `cap` values at its width
/// in `widths`.
pub fn column_mut<'b>(
    block: &'b mut [u8],
    shape: Shape,
    widths: &[u8],
    cap: usize,
    c: usize,
) -> &'b mut [u8] {
    let before: usize = widths[..c].iter().map(|&w| usize::from(w)).sum();
    let from = at(shape, cap).columns + cap * before;
    &mut block[from..][..cap * usize::from(widths[c])]
}

/// Close the block `fill` laid out at the start of `block`: move each region toward the start,
/// to lie as a block of the groups put does, then write its head. The block's length.
pub fn finish(block: &mut [u8], shape: Shape, widths: &[u8], fill: Fill) -> usize {
    let (from, to, n) = (at(shape, fill.cap), at(shape, fill.n), fill.n);
    // Each region moves no further than the one before it did, so moving them in order
    // overwrites only bytes already moved.
    let (mut src, mut dst) = (from.columns, to.columns);
    for &w in widths {
        let w = usize::from(w);
        block.copy_within(src..src + n * w, dst);
        (src, dst) = (src + fill.cap * w, dst + n * w);
    }
    block.copy_within(from.ends..from.ends + n * shape.ends(), to.ends);
    block.copy_within(from.var..from.var + fill.var, to.var);
    let len = to.var + fill.var;
    block[4..8].copy_from_slice(&(n as u32).to_le_bytes());
    block[8..12].copy_from_slice(&((len - HEAD) as u32).to_le_bytes());
    block[12] = RAW;
    let check = check(&block[4..len]);
    block[..4].copy_from_slice(&check.to_le_bytes());
    len
}

/// Bytes of the header of a run whose states have `columns` columns.
pub fn header_len(columns: usize) -> usize {
    8 + 2 * columns
}

/// Write a run's header at the start of `out`, its keys framed as `key` and its columns as
/// `columns` describes them, returning its length.
pub fn put_header(out: &mut [u8], key: Key, columns: &[u8]) -> usize {
    let len = header_len(columns.len() / 2);
    let (body, tail) = out[..len].split_at_mut(len - 4);
    body[..4].copy_from_slice(&key.word().to_le_bytes());
    body[4..].copy_from_slice(columns);
    tail.copy_from_slice(&check(body).to_le_bytes());
    len
}

/// The column description of the header at the start of `bytes`, a run's of keys framed as
/// `key` and states of `columns` columns; `None` when it is not one.
pub fn header(bytes: &[u8], key: Key, columns: usize) -> Option<&[u8]> {
    let len = header_len(columns);
    let (body, tail) = bytes.get(..len)?.split_at(len - 4);
    let whole = le_u32(body, 0) == key.word() && check(body).to_le_bytes() == tail;
    whole.then(|| &body[4..])
}

/// A merge input's place in its run: `fetched` bytes of the run have been read, its buffer
/// holds `pos..end` of them unread, and while `block` has groups (`n` above 0), that block
/// starts at `pos` and `group` is the next of them to take.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub fetched: u64,
    pub pos: usize,
    pub end: usize,
    pub block: Block,
    pub group: usize,
}

/// Move `c`'s unread bytes to the start of `buf` and say where the next read goes: after those
/// `keep` bytes, `len` bytes long (the rest of the buffer, or of the run if shorter).
pub fn refill(buf: &mut [u8], c: Cursor, run_bytes: u64) -> (usize, usize) {
    buf.copy_within(c.pos..c.end, 0);
    let keep = c.end - c.pos;
    let len = (run_bytes - c.fetched).min((buf.len() - keep) as u64) as usize;
    (keep, len)
}

/// `c` once the read [`refill`] placed, after `keep` bytes, has filled `len` bytes.
pub fn after_read(c: Cursor, keep: usize, len: usize) -> Cursor {
    Cursor {
        fetched: c.fetched + len as u64,
        end: keep + len,
        ..Cursor::default()
    }
}

/// A check of `bytes` as `n` little-endian `u32` words `w_i` (zero-padded to a whole number of
/// pairs, plus one more pair): the sum of each word weighted by the odd number `2(n - i) + 1`.
/// Changing one word by Δ changes the check by Δ times its odd weight, never 0 mod 2^32, so any
/// change within one word (any single changed bit or byte) is caught, and words that moved
/// almost always are.
///
/// That sum is `(2n + 1) Σ w_i − 2 Σ i·w_i`. Words are read in pairs, `2k` and `2k + 1`, so
/// both position weights take one multiply: `2k (w_2k + w_2k+1) + w_2k+1`.
fn check(bytes: &[u8]) -> u32 {
    let pairs = bytes.chunks_exact(8);
    let mut last = [0; 8];
    last[..pairs.remainder().len()].copy_from_slice(pairs.remainder());
    let (mut k, mut sum, mut by_position) = (0u32, 0u32, 0u32);
    let mut add = |pair: u64| {
        let (low, high) = (pair as u32, (pair >> 32) as u32);
        let both = low.wrapping_add(high);
        sum = sum.wrapping_add(both);
        by_position = by_position
            .wrapping_add(both.wrapping_mul(2 * k))
            .wrapping_add(high);
        k += 1;
    };
    for pair in pairs {
        add(le_u64(pair, 0));
    }
    add(u64::from_le_bytes(last));
    let n = 2 * k;
    sum.wrapping_mul(2 * n + 1)
        .wrapping_sub(by_position.wrapping_mul(2))
}

#[cfg(test)]
mod tests;
