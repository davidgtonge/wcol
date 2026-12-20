//! Spill segments: a header, then blocks of groups laid out by column.
//!
//! A spill writes one run: the table's groups, partition by partition ([`crate::spill`]), each
//! partition's a segment of the run. A segment opens with a header: its keys' framing, where the
//! partition's previous segment lies ([`Segment`]), each state column's kind and width
//! ([`crate::columns::Layout::describe`]), and a check of those. A partition's segments are so
//! a list, newest first, that the reducer holds only the head of.
//! Blocks follow it to the segment's end. A block is a head of [`HEAD`] bytes, then its payload,
//! regions end to end:
//!
//! - the keys: each [`Key::Fixed`] key's bytes, or the end of each varying key in the key
//!   bytes, a little-endian `u32`;
//! - each key's hash ([`crate::schema::key_hash`]), a little-endian `u64`: carried with the key, so that
//!   a partition's rebuild never hashes one;
//! - each state column, every group's value at the segment's width for it, little-endian;
//! - when groups carry sketches, the end of each group's sketches in the sketch bytes;
//! - the key bytes: the varying keys end to end;
//! - the sketch bytes: group by group, its sketches' encodings in aggregate order (the empty
//!   sketch for an empty state).
//!
//! Every region's start follows from the group count, the widths and the last key's end, so a
//! reader takes a block as it lies: its keys, its hashes and its sketches are each one slice of
//! it, as a table's batch takes them, and a column's value is a slice too. A group never
//! straddles two blocks. Only keys are ever compared, so the byte order of the framing is free.
//!
//! The head: a check of the rest of the block, the group count, the payload's length and its
//! encoding, each a little-endian `u32` but the encoding's byte. A payload is stored raw, as
//! laid out, or as LZ4 when that saves a sixteenth of it: its length as laid out, a `u32`, then
//! the LZ4 block of it. The check is of the bytes stored. [`next`] gives a block only once it
//! checks, an LZ4 one decodes to its length, and its key and sketch bytes are framed as a
//! segment's are, so that taking its groups cannot fail. The checks catch bytes changed in
//! storage, before any is decoded, and a header read with another layout's widths; they guard
//! against accidental corruption, not deliberate tampering. The encoding lies within the block,
//! so a host stores and reads a block's bytes whatever they hold.
//!
//! A writer lays a block out for the groups it holds ([`Fill`]), puts their keys and hashes at
//! once ([`keys_mut`]), each one's sketches and each column's values, and [`finish`]es it.
//!
//! A segment is read through one buffer, which holds the header and a longest block. [`next`]
//! says what the buffer's unread bytes start with: a whole block, the start of one whose rest
//! is still in the segment, nothing more, or something no segment holds. [`refill`] moves a
//! block cut off at the buffer's end to its start before the next read.

use core::ops::Range;

use crate::arena;
use crate::bytes::{le_u32, le_u64};

/// How a segment frames its keys: each the same length, or each its own, at most `max` bytes.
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

    /// The header's word for this framing.
    fn word(self) -> u32 {
        match self {
            // Keys are at most a frame payload long, so their length fits a `u32`.
            Key::Fixed(len) => len as u32,
            Key::Varies { .. } => u32::MAX,
        }
    }
}

/// What a segment's groups hold: keys framed as `key`, `state` bytes of states and `sketches`
/// held states, the `j`th text when bit `j` of `texts` is set and a sketch when not. A row's
/// held states fit a frame, so a schema has at most a few ([`Schema::max_sketch_bytes`]).
///
/// [`Schema::max_sketch_bytes`]: crate::schema::Schema::max_sketch_bytes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    pub key: Key,
    pub state: usize,
    pub sketches: usize,
    pub texts: u32,
}

impl Shape {
    /// Bytes a group takes in a block's regions, its key and sketch bytes aside.
    pub fn fixed(self) -> usize {
        self.key.slot() + HASH + self.state + self.ends()
    }

    /// Whether groups have key or sketch bytes: keys that vary, or sketches.
    pub fn varies(self) -> bool {
        matches!(self.key, Key::Varies { .. }) || self.sketches > 0
    }

    /// Bytes a key of `len` bytes adds to a block's key bytes: a varying key's own.
    pub fn key_bytes(self, len: usize) -> usize {
        match self.key {
            Key::Fixed(_) => 0,
            Key::Varies { .. } => len,
        }
    }

    /// Bytes a group's sketches' end takes: none without sketches.
    fn ends(self) -> usize {
        4 * usize::from(self.sketches > 0)
    }
}

/// Bytes of a block's head.
pub const HEAD: usize = 13;
/// Bytes of a key's hash.
const HASH: usize = 8;
/// The payload as laid out.
const RAW: u8 = 0;
/// The payload's length as laid out, then the LZ4 block of it.
const LZ4: u8 = 1;
/// The LZ4 encoder's table, which it allocates and frees on each call (`lz4_flex` takes none
/// from its caller): 4096 `u32` slots.
pub const LZ4_TABLE: usize = 16 << 10;

/// Bytes [`finish`] encodes a block of at most `room` bytes through: LZ4's longest output of
/// its payload (`lz4_flex::block::get_maximum_output_size`, which overflows), which the
/// encoder asks for whatever it writes.
pub fn zip_bytes(room: usize) -> usize {
    let payload = room.saturating_sub(HEAD);
    payload.saturating_add(payload / 10).saturating_add(20)
}

/// The bytes of a block of one group whose key is `key` bytes and sketches `sketch_bytes`; for
/// the longest of each, the least room a block needs.
pub fn block_len(shape: Shape, key: usize, sketch_bytes: usize) -> usize {
    HEAD + shape.fixed() + shape.key_bytes(key) + sketch_bytes
}

/// Where a block of `n` groups has its regions, from its start; its key bytes start at `var`.
#[derive(Clone, Copy)]
struct At {
    keys: usize,
    hashes: usize,
    columns: usize,
    ends: usize,
    var: usize,
}

fn at(shape: Shape, n: usize) -> At {
    let hashes = HEAD + n * shape.key.slot();
    let columns = hashes + n * HASH;
    let ends = columns + n * shape.state;
    At {
        keys: HEAD,
        hashes,
        columns,
        ends,
        var: ends + n * shape.ends(),
    }
}

/// A whole block, checked: `n` groups in `len` bytes, laid out where they lie, or, for an LZ4
/// block, in the first `decoded` bytes of the decode buffer, its head's aside.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Block {
    pub n: usize,
    pub len: usize,
    pub decoded: Option<usize>,
}

/// The end of group `i`'s part of the bytes whose ends lie at `ends`.
fn end(b: &[u8], ends: usize, i: usize) -> usize {
    le_u32(b, ends + 4 * i) as usize
}

/// Where group `i`'s part of those bytes starts: where the group before's ends.
fn start(b: &[u8], ends: usize, i: usize) -> usize {
    match i {
        0 => 0,
        _ => end(b, ends, i - 1),
    }
}

/// The key bytes of the block `b` of `n` groups: the last varying key's end.
fn key_bytes(b: &[u8], shape: Shape, a: At, n: usize) -> usize {
    match (shape.key, n) {
        (Key::Varies { .. }, 1..) => end(b, a.keys, n - 1),
        _ => 0,
    }
}

/// Where the block `b` of `n` groups holds its keys end to end: its keys region for fixed keys,
/// else its key bytes.
pub fn keys(b: &[u8], shape: Shape, n: usize) -> Range<usize> {
    let a = at(shape, n);
    match shape.key {
        Key::Fixed(len) => a.keys..a.keys + n * len,
        Key::Varies { .. } => a.var..a.var + key_bytes(b, shape, a, n),
    }
}

/// Where group `i`'s key lies in the block `b` of `n` groups' [`keys`], from their start.
pub fn key_in(b: &[u8], shape: Shape, n: usize, i: usize) -> Range<usize> {
    match shape.key {
        Key::Fixed(len) => i * len..(i + 1) * len,
        Key::Varies { .. } => {
            let keys = at(shape, n).keys;
            start(b, keys, i)..end(b, keys, i)
        }
    }
}

/// Group `i`'s key's hash, in the block `b` of `n` groups.
pub fn hash(b: &[u8], shape: Shape, n: usize, i: usize) -> u64 {
    le_u64(b, at(shape, n).hashes + HASH * i)
}

/// Where the block `b` of `n` groups holds its sketches end to end: empty without sketches.
pub fn sketch_bytes(b: &[u8], shape: Shape, n: usize) -> Range<usize> {
    let a = at(shape, n);
    let from = a.var + key_bytes(b, shape, a, n);
    match (shape.sketches, n) {
        (0, _) | (_, 0) => from..from,
        _ => from..from + end(b, a.ends, n - 1),
    }
}

/// Where group `i`'s sketches lie in the block `b` of `n` groups' [`sketch_bytes`], from their
/// start: empty without sketches.
pub fn sketches_in(b: &[u8], shape: Shape, n: usize, i: usize) -> Range<usize> {
    match shape.sketches {
        0 => 0..0,
        _ => {
            let ends = at(shape, n).ends;
            start(b, ends, i)..end(b, ends, i)
        }
    }
}

/// State column `c` of the block `b` of `n` groups, its columns at `widths`: each group's
/// value, `widths[c]` bytes.
pub fn column<'b>(b: &'b [u8], shape: Shape, widths: &[u8], n: usize, c: usize) -> &'b [u8] {
    let before: usize = widths[..c].iter().map(|&w| usize::from(w)).sum();
    &b[at(shape, n).columns + n * before..][..n * usize::from(widths[c])]
}

/// What a buffer's unread bytes start with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// A whole block.
    Block(Block),
    /// The start of a block whose rest is still in the segment, or nothing yet.
    Refill,
    /// Nothing, and the segment has nothing more.
    Exhausted,
    /// A block longer than `room`, a payload whose check does not match, an LZ4 payload that
    /// does not decode to its length, key or sketch bytes not framed as a segment's, or a block
    /// the segment ends partway through.
    Corrupt,
}

/// What `unread`, `place` bytes into its segment, starts with: `more` when the segment has bytes
/// not yet read, `room` the most bytes a block takes. An LZ4 block is decoded into `decoded`,
/// `room` bytes.
pub fn next(
    unread: &[u8],
    place: u64,
    more: bool,
    shape: Shape,
    room: usize,
    decoded: &mut [u8],
) -> Next {
    let Some(head) = unread.get(..HEAD) else {
        return match (more, unread.is_empty()) {
            (true, _) => Next::Refill,
            (false, true) => Next::Exhausted,
            (false, false) => Next::Corrupt,
        };
    };
    let (n, payload) = (le_u32(head, 4) as usize, le_u32(head, 8) as usize);
    if n == 0 || head[12] > LZ4 || payload > room.saturating_sub(HEAD) {
        return Next::Corrupt;
    }
    let Some(b) = unread.get(..HEAD + payload) else {
        return match more {
            true => Next::Refill,
            false => Next::Corrupt,
        };
    };
    if placed(check(&b[4..]), place) != le_u32(head, 0) {
        return Next::Corrupt;
    }
    let (laid, decoded) = match head[12] {
        RAW => (b, None),
        _ => match decode(&b[HEAD..], room, decoded) {
            Some(len) => (&decoded[..len], Some(len)),
            None => return Next::Corrupt,
        },
    };
    match framed(laid, shape, n) {
        true => Next::Block(Block {
            n,
            len: b.len(),
            decoded,
        }),
        false => Next::Corrupt,
    }
}

/// Decode the LZ4 `payload` into `out` after a head's bytes: the block's length as laid out,
/// head included, when the payload decodes to the length it starts with, at most `room`.
fn decode(payload: &[u8], room: usize, out: &mut [u8]) -> Option<usize> {
    let len = HEAD.checked_add(le_u32(payload.get(..4)?, 0) as usize)?;
    let laid = out.get_mut(HEAD..len).filter(|_| len <= room)?;
    match lz4_flex::block::decompress_into(&payload[4..], laid) {
        Ok(decoded) if HEAD + decoded == len => Some(len),
        _ => None,
    }
}

/// Whether the block `b` of `n` groups has room for their regions, then key bytes that are its
/// groups' keys, each no longer than any group's, and sketch bytes that are their sketches, end
/// to end.
fn framed(b: &[u8], shape: Shape, n: usize) -> bool {
    let var = n
        .checked_mul(shape.fixed())
        .and_then(|fixed| fixed.checked_add(HEAD))
        .filter(|&var| var <= b.len());
    let Some(var) = var else {
        return false;
    };
    let (a, bytes, mut keys) = (at(shape, n), &b[var..], 0);
    if let Key::Varies { max } = shape.key {
        for i in 0..n {
            let key = end(b, a.keys, i);
            if key < keys || key - keys > max || key > bytes.len() {
                return false;
            }
            keys = key;
        }
    }
    let (sketches, mut done) = (&bytes[keys..], 0);
    if shape.sketches == 0 {
        return sketches.is_empty();
    }
    for i in 0..n {
        let to = end(b, a.ends, i);
        if to < done || to > sketches.len() || !held_framed(&sketches[done..to], shape) {
            return false;
        }
        done = to;
    }
    done == sketches.len()
}

/// Whether `bytes` are a group's held states end to end, each of its kind in `shape`.
fn held_framed(bytes: &[u8], shape: Shape) -> bool {
    let mut at = 0;
    for j in 0..shape.sketches {
        let kind = match shape.texts >> j & 1 {
            0 => arena::Kind::Sketch,
            _ => arena::Kind::Text,
        };
        let len = bytes
            .get(at..at + arena::HEAD)
            .and_then(|head| kind.framed_len(head));
        match len {
            Some(len) => at += len,
            None => return false,
        }
    }
    at == bytes.len()
}

/// A block being written: laid out for `n` groups whose varying keys take `key_bytes`, the
/// sketches of `put` of them put so far, `sketch` bytes long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fill {
    n: usize,
    key_bytes: usize,
    put: usize,
    sketch: usize,
}

impl Fill {
    /// Laid out for `n` groups whose varying keys take `key_bytes`, none put yet.
    pub fn new(n: usize, key_bytes: usize) -> Self {
        Self {
            n,
            key_bytes,
            put: 0,
            sketch: 0,
        }
    }
}

/// The regions of a block that its groups' keys go in, all at once: their bytes end to end in
/// `bytes`, the keys region for [`Key::Fixed`] keys and the key bytes for varying ones, each
/// varying key's end in `ends`, the keys region, and their hashes in `hashes`.
pub struct KeysMut<'b> {
    pub ends: &'b mut [u8],
    pub bytes: &'b mut [u8],
    pub hashes: &'b mut [u8],
}

/// The regions of `block`, laid out for `fill`'s groups, that their keys go in.
pub fn keys_mut(block: &mut [u8], shape: Shape, fill: Fill) -> KeysMut<'_> {
    let a = at(shape, fill.n);
    let (slots, rest) = block[a.keys..].split_at_mut(a.hashes - a.keys);
    let (hashes, rest) = rest.split_at_mut(a.columns - a.hashes);
    match shape.key {
        Key::Fixed(_) => KeysMut {
            ends: &mut [],
            bytes: slots,
            hashes,
        },
        Key::Varies { .. } => KeysMut {
            ends: slots,
            bytes: &mut rest[a.var - a.columns..][..fill.key_bytes],
            hashes,
        },
    }
}

/// Put the next group of `fill`'s held states in `block`, after its key bytes: each its kind's
/// encoding, as long as that is.
pub fn put_sketches<'a>(
    block: &mut [u8],
    shape: Shape,
    fill: &mut Fill,
    sketches: impl Iterator<Item = &'a [u8]>,
) {
    let (a, i) = (at(shape, fill.n), fill.put);
    let from = a.var + fill.key_bytes;
    for sketch in sketches {
        block[from + fill.sketch..][..sketch.len()].copy_from_slice(sketch);
        fill.sketch += sketch.len();
    }
    block[a.ends + 4 * i..][..4].copy_from_slice(&(fill.sketch as u32).to_le_bytes());
    fill.put = i + 1;
}

/// Column `c`'s region of a block laid out for `n` groups: room for `n` values at its width in
/// `widths`.
pub fn column_mut<'b>(
    block: &'b mut [u8],
    shape: Shape,
    widths: &[u8],
    n: usize,
    c: usize,
) -> &'b mut [u8] {
    let before: usize = widths[..c].iter().map(|&w| usize::from(w)).sum();
    let from = at(shape, n).columns + n * before;
    &mut block[from..][..n * usize::from(widths[c])]
}

/// Whether a run that tried LZ4 (`zip`) still tries it after a block of `len` bytes, stored as
/// LZ4 (`zipped`) or raw, out of `room`. A block of a quarter of the room or more that stays raw
/// ends it: a run's blocks hold the same columns, and trying costs as much as compressing. A
/// shorter one, such as a partition's last, says little of the rest.
pub fn still_zips(zip: bool, zipped: bool, len: usize, room: usize) -> bool {
    zipped || zip && len < room / 4
}

/// Close the block `fill` laid out at the start of `block`, `place` bytes into its segment, every
/// group put: store its payload as LZ4 through `zip` when that saves a sixteenth of it, raw when
/// not, when there is no `zip` or when it is shorter than [`zip_bytes`] asks, and write its
/// head. The block's length, and whether it is stored as LZ4.
pub fn finish(
    block: &mut [u8],
    place: u64,
    shape: Shape,
    fill: Fill,
    zip: Option<&mut [u8]>,
) -> (usize, bool) {
    let laid = at(shape, fill.n).var + fill.key_bytes + fill.sketch;
    let payload = laid - HEAD;
    let zipped = zip.and_then(|zip| {
        let z = lz4_flex::block::compress_into(&block[HEAD..laid], zip).ok()?;
        Some((z, zip))
    });
    let (len, encoding) = match zipped {
        Some((z, zip)) if 4 + z <= payload - payload / 16 => {
            block[HEAD..HEAD + 4].copy_from_slice(&(payload as u32).to_le_bytes());
            block[HEAD + 4..HEAD + 4 + z].copy_from_slice(&zip[..z]);
            (HEAD + 4 + z, LZ4)
        }
        _ => (laid, RAW),
    };
    block[4..8].copy_from_slice(&(fill.n as u32).to_le_bytes());
    block[8..12].copy_from_slice(&((len - HEAD) as u32).to_le_bytes());
    block[12] = encoding;
    let check = placed(check(&block[4..len]), place);
    block[..4].copy_from_slice(&check.to_le_bytes());
    (len, encoding == LZ4)
}

/// A block's check bound to its place in its segment: segments hold groups in no order, so the
/// check is what tells a block read from another place, or a copy of another block, from its
/// own.
fn placed(check: u32, place: u64) -> u32 {
    check ^ place as u32 ^ (place >> 32) as u32
}

/// Where a segment lies: `bytes` from `offset` of run `run`, whose first `memory` bytes are kept
/// in memory and the rest on the host, from its offset 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    pub run: u64,
    pub offset: u64,
    pub bytes: u64,
    pub memory: u64,
}

/// Bytes of a header's link to the previous segment: [`Segment`]'s words, all 0 for none. A
/// segment holds its header, so none is 0 bytes long.
const LINK: usize = 32;

/// Bytes of the header of a segment whose states have `columns` columns.
pub fn header_len(columns: usize) -> usize {
    8 + LINK + 2 * columns
}

/// Write a segment's header at the start of `out`, its keys framed as `key`, the partition's
/// previous segment `previous`, and its columns as `columns` describes them, returning its
/// length.
pub fn put_header(out: &mut [u8], key: Key, previous: Option<Segment>, columns: &[u8]) -> usize {
    let len = header_len(columns.len() / 2);
    let (body, tail) = out[..len].split_at_mut(len - 4);
    body[..4].copy_from_slice(&key.word().to_le_bytes());
    let s = previous.map_or([0; 4], |s| [s.run, s.offset, s.bytes, s.memory]);
    for (word, at) in s.iter().zip(body[4..4 + LINK].chunks_exact_mut(8)) {
        at.copy_from_slice(&word.to_le_bytes());
    }
    body[4 + LINK..].copy_from_slice(columns);
    tail.copy_from_slice(&check(body).to_le_bytes());
    len
}

/// The previous segment and the column description of the header at the start of `bytes`, a
/// segment's of keys framed as `key` and states of `columns` columns; `None` when it is not one.
pub fn header(bytes: &[u8], key: Key, columns: usize) -> Option<(Option<Segment>, &[u8])> {
    let len = header_len(columns);
    let (body, tail) = bytes.get(..len)?.split_at(len - 4);
    let whole = le_u32(body, 0) == key.word() && check(body).to_le_bytes() == tail;
    let word = |i: usize| le_u64(body, 4 + 8 * i);
    let previous = Segment {
        run: word(0),
        offset: word(1),
        bytes: word(2),
        memory: word(3),
    };
    let previous = (previous.bytes > 0).then_some(previous);
    whole.then(|| (previous, &body[4 + LINK..]))
}

/// A reader's place in its segment: `fetched` bytes of the segment have been read, its buffer
/// holds `pos..end` of them unread, and while `block` has groups (`n` above 0), that block
/// starts at `pos`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub fetched: u64,
    pub pos: usize,
    pub end: usize,
    pub block: Block,
}

/// Move `c`'s unread bytes to the start of `buf` and say where the next read goes: after those
/// `keep` bytes, `len` bytes long (the rest of the buffer, or of the segment if shorter).
pub fn refill(buf: &mut [u8], c: Cursor, segment_bytes: u64) -> (usize, usize) {
    buf.copy_within(c.pos..c.end, 0);
    let keep = c.end - c.pos;
    let len = (segment_bytes - c.fetched).min((buf.len() - keep) as u64) as usize;
    (keep, len)
}

/// Where `c`'s unread bytes start in its segment.
pub fn place(c: Cursor) -> u64 {
    c.fetched - (c.end - c.pos) as u64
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
