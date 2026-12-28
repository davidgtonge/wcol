//! Writing frames: a States frame from the groups a [`Rows`] gives, and a Raw frame from a
//! forwarding scan's rows, filled in its slot.

use super::open::{fingerprint, has_sketches};
use super::{
    bytes, fits, offsets_bytes, raw_bytes, row_sketch_bytes, Label, HEADER, MAGIC, RANKED, RAW,
    VERSION,
};
use crate::agg;
use crate::arena::Slot;
use crate::bytes::copy_short;
use crate::pack::Packing;
use crate::raw;
use crate::schema::Schema;
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_PAYLOAD};
use crate::table::Batch;

/// The groups a frame is written from, in frame order: a [`Batch`], or a sender's own store
/// of them read in place, so a frame is encoded straight from where its groups live.
pub trait Rows {
    /// How many groups.
    fn count(&self) -> usize;
    /// Group `i`'s key, as the frame's schema's tables store it ([`Schema::packing`]).
    fn key(&self, i: usize) -> &[u8];
    /// Group `i`'s key's hash ([`crate::schema::key_hash`]).
    fn hash(&self, i: usize) -> u64;
    /// Group `i`'s states, `words` of them, and the bytes their sketch slots point into: read
    /// where they lie, or written into the source's own scratch.
    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]);
    /// Every group's states, `words` of them each as [`Rows::row`] gives them, little-endian
    /// and end to end in `out`: written as they lie, a table's a column at a time.
    fn put_rows(&mut self, words: usize, out: &mut [u8]);
    /// Every group's key and hash, as [`put_keyed`] writes them, a table's read where they lie
    /// a store at a time. Returns the key bytes.
    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        let keyed = (0..self.count()).map(|i| (self.key(i), self.hash(i)));
        put_keyed(keyed, ends, bytes, 0, hashes)
    }
}

impl<R: Rows + ?Sized> Rows for &mut R {
    fn count(&self) -> usize {
        R::count(self)
    }

    fn key(&self, i: usize) -> &[u8] {
        R::key(self, i)
    }

    fn hash(&self, i: usize) -> u64 {
        R::hash(self, i)
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        R::row(self, i, words)
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        R::put_rows(self, words, out)
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        R::put_keys(self, ends, bytes, hashes)
    }
}

impl Rows for Batch<'_> {
    fn count(&self) -> usize {
        Batch::len(self)
    }

    fn key(&self, i: usize) -> &[u8] {
        Batch::key(self, i)
    }

    fn hash(&self, i: usize) -> u64 {
        self.hashes[i]
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        (&self.rows[i * words..][..words], self.sketches)
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        put_words(&self.rows[..self.len() * words], out);
    }
}

/// `words` little-endian and end to end in `out`.
fn put_words(words: &[u64], out: &mut [u8]) {
    for (to, word) in out.chunks_exact_mut(8).zip(words) {
        to.copy_from_slice(&word.to_le_bytes());
    }
}

/// How many of `rows`, from the first, one frame of `schema` holds in `payload` bytes, and that
/// frame's payload bytes: the layout a frame is then written to, decided before any byte is.
pub fn fitting(schema: &Schema, payload: usize, rows: &mut impl Rows) -> (usize, usize) {
    let (sketched, rw) = (has_sketches(schema), schema.row_words());
    // Packed keys without sketches make every row the same size.
    if let (Packing::Fixed(fixed), false) = (schema.packing(), sketched) {
        let (key, empty) = (fixed.key_len(), bytes(schema, 0, 0, 0));
        let row = bytes(schema, 1, key, 0) - empty;
        let n = (payload.saturating_sub(empty) / row).min(rows.count());
        return (n, bytes(schema, n, n * key, 0));
    }
    let (mut keys, mut sketches) = (0, 0);
    for n in 0..rows.count() {
        let key = rows.key(n).len();
        let sketch = match sketched {
            true => {
                let (row, arena) = rows.row(n, rw);
                row_sketch_bytes(schema, row, arena)
            }
            false => 0,
        };
        if !fits(schema, payload, n + 1, keys + key, sketches + sketch) {
            return (n, bytes(schema, n, keys, sketches));
        }
        (keys, sketches) = (keys + key, sketches + sketch);
    }
    (rows.count(), bytes(schema, rows.count(), keys, sketches))
}

/// Write `rows`, groups of `schema` that [`fits`] one frame, as a Partial frame at the start of
/// `out`, and return its length. Keys go as `rows` hold them, as the schema's tables store
/// them, which is how the frame's reader stores them too.
pub fn encode(
    out: &mut [u8],
    schema: &Schema,
    label: Label,
    passed: u64,
    mut rows: impl Rows,
) -> usize {
    let (n, rw) = (rows.count(), schema.row_words());
    let key_len = (0..n).map(|i| rows.key(i).len()).sum();
    // Rows are read one at a time only for their sketches.
    let sketch_bytes = match has_sketches(schema) {
        false => 0,
        true => (0..n)
            .map(|i| {
                let (row, sketches) = rows.row(i, rw);
                row_sketch_bytes(schema, row, sketches)
            })
            .sum(),
    };
    let len = bytes(schema, n, key_len, sketch_bytes);
    debug_assert!(len <= MAX_PAYLOAD);
    let p = &mut out[HEADER_BYTES..][..len];
    let flags = if label.ranked { RANKED } else { 0 };
    put_header(p, schema, flags, label, passed, [n, key_len, sketch_bytes]);
    let (row_bytes, rest) = p[HEADER..].split_at_mut(8 * rw * n);
    let keyed = put_keys(rest, schema, [n, key_len], |ends, bytes, hashes| {
        rows.put_keys(ends, bytes, hashes)
    });
    rows.put_rows(rw, row_bytes);
    if has_sketches(schema) {
        put_sketches(schema, &mut rows, row_bytes, &mut rest[keyed..]);
    }
    write_header(out, FrameKind::Partial, len);
    HEADER_BYTES + len
}

/// Point the held states of `rows`, already in `row_bytes`, at their bytes, which go end to end
/// into `out` in row order: each state's count, then its slot in this frame.
fn put_sketches(schema: &Schema, rows: &mut impl Rows, row_bytes: &mut [u8], out: &mut [u8]) {
    let (rw, mut at) = (schema.row_words(), 0);
    for (i, to) in row_bytes.chunks_exact_mut(8 * rw).enumerate() {
        let (row, sketches) = rows.row(i, rw);
        for (kind, span) in agg::held_spans(schema.aggs()) {
            let w = &row[span.clone()];
            let state = match w[0] {
                0 => [0, 0],
                count => {
                    let sketch = agg::held_in(kind, w, sketches);
                    let slot = Slot::of(at..at + sketch.len());
                    out[slot.range()].copy_from_slice(sketch);
                    at += sketch.len();
                    [count, slot.word()]
                }
            };
            put_words(&state, &mut to[8 * span.start..]);
        }
    }
}

/// Write the header of a frame of `schema` at the start of `p`: `counts` are its rows, key
/// bytes, and sketch or input bytes.
fn put_header(
    p: &mut [u8],
    schema: &Schema,
    flags: u8,
    label: Label,
    passed: u64,
    counts: [usize; 3],
) {
    p[..4].copy_from_slice(MAGIC);
    p[4] = VERSION;
    p[5] = flags;
    p[6..8].fill(0);
    p[8..16].copy_from_slice(&fingerprint(schema).to_le_bytes());
    p[16..20].copy_from_slice(&label.limit.to_le_bytes());
    p[20..24].copy_from_slice(&label.offset.to_le_bytes());
    p[24..32].copy_from_slice(&passed.to_le_bytes());
    for (at, value) in [32, 36, 40].into_iter().zip(counts) {
        // Within a payload, so each fits a `u32`.
        p[at..at + 4].copy_from_slice(&(value as u32).to_le_bytes());
    }
    p[44..48].fill(0);
}

/// Lay out `n` keys' hashes, their offsets when a key part is a string, and the keys, `key_bytes`
/// of them, at the start of `out`, and have `write` put them there ([`put_keyed`]): offsets
/// past the first, which is 0, keys and hashes, returning the key bytes. Returns the bytes.
fn put_keys(
    out: &mut [u8],
    schema: &Schema,
    [n, key_bytes]: [usize; 2],
    write: impl FnOnce(&mut [u8], &mut [u8], &mut [u8]) -> usize,
) -> usize {
    let (hashes, rest) = out.split_at_mut(8 * n);
    let (offsets, rest) = rest.split_at_mut(offsets_bytes(schema, n));
    let ends = match offsets.split_at_mut_checked(4) {
        Some((first, ends)) => {
            first.fill(0);
            ends
        }
        None => offsets,
    };
    let written = write(ends, &mut rest[..key_bytes], hashes);
    debug_assert_eq!(written, key_bytes);
    8 * n + offsets_bytes(schema, n) + key_bytes
}

/// Put `keyed`'s keys end to end in `bytes`, after the `held` bytes of keys there, each one's
/// end after it, a little-endian `u32`, in `ends` while it has room, and each one's hash,
/// little-endian, in `hashes`: how a frame and a spill block lay keys out. Returns the key
/// bytes.
pub(crate) fn put_keyed<'k>(
    keyed: impl Iterator<Item = (&'k [u8], u64)>,
    ends: &mut [u8],
    bytes: &mut [u8],
    held: usize,
    hashes: &mut [u8],
) -> usize {
    let (mut end, mut ends) = (held, ends.chunks_exact_mut(4));
    for ((key, hash), to) in keyed.zip(hashes.chunks_exact_mut(8)) {
        to.copy_from_slice(&hash.to_le_bytes());
        copy_short(&mut bytes[end..end + key.len()], key);
        end += key.len();
        if let Some(to) = ends.next() {
            // Within a frame or a block, whose length fits a `u32`.
            to.copy_from_slice(&(end as u32).to_le_bytes());
        }
    }
    end
}

/// A Raw frame's rows and their keys' bytes: what one holds, or has room for while it is open
/// in its slot, filling with forwarded rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RawRows {
    pub rows: usize,
    pub key_bytes: usize,
}

/// Where a Raw frame has its parts, from the start of its slot: its keys' hashes, their
/// offsets, the keys and the inputs.
#[derive(Clone, Copy)]
pub(crate) struct RawParts {
    hashes: usize,
    offsets: usize,
    keys: usize,
    pub(crate) inputs: usize,
}

/// The parts of a Raw frame of `schema` with room for `rows`. A frame that holds as many rows
/// has them there too.
pub(crate) fn raw_parts(schema: &Schema, rows: RawRows) -> RawParts {
    let hashes = HEADER_BYTES + HEADER;
    let offsets = hashes + 8 * rows.rows;
    let keys = offsets + offsets_bytes(schema, rows.rows);
    RawParts {
        hashes,
        offsets,
        keys,
        inputs: keys + rows.key_bytes,
    }
}

/// The bytes forwarded rows take in a Raw frame.
#[derive(Clone, Copy)]
pub(crate) struct RawSizes {
    /// Their inputs' header.
    pub head: usize,
    /// A row's inputs.
    pub inputs: usize,
    /// A row's key, on average.
    pub key: usize,
}

/// The room a Raw frame of `schema` opened in `payload` bytes leaves for rows of `sizes`: as
/// many rows as fit, and the rest for keys. `None` when not one row fits.
pub(crate) fn raw_room(schema: &Schema, payload: usize, sizes: RawSizes) -> Option<RawRows> {
    let free = payload.checked_sub(HEADER + offsets_bytes(schema, 0) + sizes.head)?;
    let row = 8 + offsets_bytes(schema, 1) - offsets_bytes(schema, 0) + sizes.inputs;
    let rows = (free / (row + sizes.key)).max(1);
    let key_bytes = match schema.packing() {
        Packing::Fixed(fixed) => rows * fixed.key_len(),
        Packing::Canonical => free.checked_sub(rows * row)?,
    };
    Some(RawRows { rows, key_bytes }).filter(|_| rows * row + key_bytes <= free)
}

/// Add `keyed`'s keys, each as `schema` stores it, and their hashes, to the open Raw frame in
/// `out`, which has room for `room` and holds `held`, as many as fit. Returns what it then
/// holds.
pub(crate) fn put_raw_keys<'k>(
    out: &mut [u8],
    schema: &Schema,
    room: RawRows,
    held: RawRows,
    keyed: impl ExactSizeIterator<Item = (&'k [u8], u64)> + Clone,
) -> RawRows {
    let rows = keyed.len().min(room.rows - held.rows);
    let n = match schema.packing() {
        // The room has a key's bytes for each row.
        Packing::Fixed(_) => rows,
        Packing::Canonical => {
            let free = room.key_bytes - held.key_bytes;
            let mut bytes = 0;
            keyed
                .clone()
                .take(rows)
                .take_while(|(key, _)| {
                    bytes += key.len();
                    bytes <= free
                })
                .count()
        }
    };
    let parts = raw_parts(schema, room);
    let (head, bytes) = out.split_at_mut(parts.keys);
    let (head, ends) = head.split_at_mut(parts.offsets);
    let ends = match offsets_bytes(schema, 0) {
        0 => &mut [][..],
        _ => {
            if held.rows == 0 {
                ends[..4].fill(0);
            }
            &mut ends[4 * (held.rows + 1)..][..4 * n]
        }
    };
    let hashes = &mut head[parts.hashes + 8 * held.rows..][..8 * n];
    let bytes = &mut bytes[..room.key_bytes];
    RawRows {
        rows: held.rows + n,
        // `hashes` has room for `n`, so the first `n` are put.
        key_bytes: put_keyed(keyed, ends, bytes, held.key_bytes, hashes),
    }
}

/// Close the open Raw frame of `schema` in `out`, which has room for `room` and holds `held`:
/// move each part down to where a frame of what it holds has it, and head it, with `passed`
/// rows. Returns its length.
pub(crate) fn close_raw(
    out: &mut [u8],
    schema: &Schema,
    room: RawRows,
    held: RawRows,
    passed: u64,
) -> usize {
    let (from, to) = (raw_parts(schema, room), raw_parts(schema, held));
    let aggs = schema.aggs().len();
    let inputs = raw::compact(&mut out[from.inputs..], aggs, room.rows, held.rows);
    // Each part moves down, after the one before it, so none is written over before it moves.
    for (from, to, len) in [
        (from.offsets, to.offsets, offsets_bytes(schema, held.rows)),
        (from.keys, to.keys, held.key_bytes),
        (from.inputs, to.inputs, inputs),
    ] {
        if from != to {
            out.copy_within(from..from + len, to);
        }
    }
    let len = raw_bytes(schema, held.rows, held.key_bytes, inputs);
    debug_assert!(len <= MAX_PAYLOAD);
    let counts = [held.rows, held.key_bytes, inputs];
    put_header(
        &mut out[HEADER_BYTES..],
        schema,
        RAW,
        Label::NONE,
        passed,
        counts,
    );
    write_header(out, FrameKind::Partial, len);
    HEADER_BYTES + len
}
