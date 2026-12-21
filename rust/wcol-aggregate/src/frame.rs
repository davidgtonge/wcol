//! The partial frame: how a job's rows travel to a reducer, and how a reducer sends its groups
//! on (`docs/native-frames.md`).
//!
//! A frame is of one of two kinds, fixed width and little-endian after a header. A States frame
//! is a [`Batch`] written out: a table's groups, as a scan's combiner flushes them, a reducer
//! outputs them, or a spill run's are staged. A Raw frame is a forwarding scan's rows, its
//! aggregates' inputs sent as the scan's columns hold them ([`crate::raw`]).
//!
//! ```text
//! header     "V2PF", version 5, flags (bit 0: ranked, bit 1: raw), 2 zero bytes, the schema's
//!            fingerprint u64, LIMIT u32 (u32::MAX for none), OFFSET u32, passed rows u64,
//!            rows u32, key bytes u32, held bytes u32 (Raw: input bytes), 4 zero bytes
//! rows       States only: rows × row_words u64, as `agg` lays them out; a held state's slot
//!            (a sketch's, a text value's) is its place in the frame's held bytes, and 0 when
//!            its state is empty
//! hashes     rows × u64, each key's hash (`schema::key_hash`), so that no reducer hashes a key again
//! key_offs   (rows + 1) × u32, from 0 to the key bytes, only when a key part is a string: a
//!            packed key is the packing's length
//! keys       the keys as the schema's tables store them: packed when no part is a string
//!            (`pack.rs`), else canonical (`key.rs`). A combiner sends its keys as they lie,
//!            and a reducer stores them so, neither packing nor unpacking them
//! held       States: the non-empty held states, row by row, end to end
//! inputs     Raw: the rows' aggregate inputs, a column at a time ([`crate::raw`])
//! ```
//!
//! Nothing is compressed, in process or between Durable Objects: in process a frame is copied
//! once. [`open`] checks a frame whole, once, so that everything after reads it without
//! checks: every key is canonical or packs a canonical key, every state one the reducer can
//! hold, every held state valid, of its aggregate's kind and in its place, and every input one
//! its aggregates read. A frame this process wrote is checked but for its keys' canonical
//! form ([`Origin`]).
//! Hashes are not checked: that would cost the hashing they save. A wrong one splits its key's
//! group in two, and harms nothing else. [`decode_rows`] reads a Raw frame's rows as the states
//! of groups of a row each, so a reducer applies either kind as it applies a States frame.

use core::ops::Range;

use crate::agg::{self, Agg, MAX_COUNT};
use crate::arena::{self, Arena, Slot};
use crate::bytes::{copy_short, le_u32, le_u64};
use crate::pack::{Fixed, Packing};
use crate::raw;
use crate::schema::{fnv, is_canonical_key, packed_key_check, Schema};
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_PAYLOAD};
use crate::table::Batch;

const MAGIC: &[u8; 4] = b"V2PF";
/// 5 since a pair's COUNT(DISTINCT) state stopped being read: a combiner of COUNT(DISTINCT)s
/// alone sends counts of 0, which a reducer of version 4 would count as no values.
const VERSION: u8 = 5;
const RANKED: u8 = 1;
const RAW: u8 = 2;
/// Header bytes: a multiple of 8, so rows start 8-aligned in a payload.
pub const HEADER: usize = 48;

/// A frame's LIMIT (`u32::MAX` for none), OFFSET, and whether its groups were ranked by a
/// count: what the reducer that wrote it was given. Reducers ignore their inputs' labels and
/// stamp their own, and the finaliser applies the query's LIMIT from its own program.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Label {
    pub limit: u32,
    pub offset: u32,
    pub ranked: bool,
}

impl Label {
    /// No LIMIT, no OFFSET, not ranked.
    pub const NONE: Label = Label {
        limit: u32::MAX,
        offset: 0,
        ranked: false,
    };
}

/// What a frame's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Groups' states, as a table holds them.
    States,
    /// A forwarding scan's rows, their aggregates' inputs as its columns hold them.
    Raw,
}

/// A frame [`open`] has checked, and where its parts lie in its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub label: Label,
    pub passed_rows: u64,
    pub rows: usize,
    kind: Kind,
    hashes: usize,
    /// The key offsets, when a key part is a string.
    offsets: Option<usize>,
    keys: (usize, usize),
    /// A States frame's sketches, or a Raw frame's inputs.
    tail: (usize, usize),
}

impl Header {
    /// The frame's keys, as its schema's tables store them ([`Schema::packing`]).
    pub fn keys<'a>(&self, payload: &'a [u8]) -> &'a [u8] {
        &payload[self.keys.0..self.keys.1]
    }

    /// The frame's sketches, where its rows' sketch slots point: none in a Raw frame.
    pub fn sketches<'a>(&self, payload: &'a [u8]) -> &'a [u8] {
        match self.kind {
            Kind::States => &payload[self.tail.0..self.tail.1],
            Kind::Raw => &[],
        }
    }
}

/// Why [`open`] rejected a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Not a frame of this version: its magic, version, flags or zero bytes.
    Header,
    /// A frame of another schema.
    Schema,
    /// The payload is not as long as its header's counts make it.
    Length,
    /// Key offsets that do not start at 0, decrease, or do not end at the key bytes.
    Offsets,
    /// A key that is not one the schema's tables store: not a canonical key, or longer than
    /// any group's, or packed, one that does not pack a canonical key.
    Key,
    /// A state the reducer cannot hold: a count past [`MAX_COUNT`], or a float MIN or MAX
    /// that is not canonical.
    State,
    /// A held state that is not a valid one of its aggregate's kind, or held states that do not
    /// lie end to end in row order.
    Sketch,
    /// A Raw frame's inputs that are not its aggregates': an aggregate reading a column of a
    /// kind it cannot, a column no aggregate reads, or columns that are not the bytes left.
    Inputs,
}

/// Frames sent or taken: how many, their rows and bytes, and the smallest and largest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameStats {
    pub frames: u64,
    pub rows: u64,
    pub bytes: u64,
    pub bytes_min: u64,
    pub bytes_max: u64,
}

impl FrameStats {
    /// Count one frame of `len` bytes and `rows` rows.
    pub fn note(&mut self, len: usize, rows: usize) {
        let one = Self {
            frames: 1,
            rows: rows as u64,
            bytes: len as u64,
            bytes_min: len as u64,
            bytes_max: len as u64,
        };
        self.absorb(one);
    }

    /// Fold `other` into this total: a smallest of no frames is none.
    pub fn absorb(&mut self, other: Self) {
        self.bytes_min = match (self.frames, other.frames) {
            (0, _) => other.bytes_min,
            (_, 0) => self.bytes_min,
            _ => self.bytes_min.min(other.bytes_min),
        };
        self.bytes_max = self.bytes_max.max(other.bytes_max);
        self.frames += other.frames;
        self.rows += other.rows;
        self.bytes += other.bytes;
    }
}

/// The payload bytes of a States frame of `rows` rows of `schema`, with `key_bytes` of keys and
/// `sketch_bytes` of sketches.
pub fn bytes(schema: &Schema, rows: usize, key_bytes: usize, sketch_bytes: usize) -> usize {
    HEADER + rows * 8 * schema.row_words() + keyed_bytes(schema, rows, key_bytes) + sketch_bytes
}

/// The payload bytes of a Raw frame of `rows` rows of `schema`, with `key_bytes` of keys and
/// `input_bytes` of inputs.
pub(crate) fn raw_bytes(
    schema: &Schema,
    rows: usize,
    key_bytes: usize,
    input_bytes: usize,
) -> usize {
    HEADER + keyed_bytes(schema, rows, key_bytes) + input_bytes
}

/// The bytes of `rows` keys' hashes, their offsets when a key part is a string, and
/// `key_bytes` of keys.
fn keyed_bytes(schema: &Schema, rows: usize, key_bytes: usize) -> usize {
    8 * rows + offsets_bytes(schema, rows) + key_bytes
}

fn offsets_bytes(schema: &Schema, rows: usize) -> usize {
    match schema.packing() {
        Packing::Fixed(_) => 0,
        Packing::Canonical => 4 * (rows + 1),
    }
}

/// The most payload bytes a frame of one row of `schema` with `key_bytes` of key takes: a States
/// frame's with its sketches at their largest, or a Raw frame's with its inputs at theirs.
pub fn one_row_bytes(schema: &Schema, key_bytes: usize) -> usize {
    let states = bytes(schema, 1, key_bytes, schema.max_sketch_bytes());
    let raw = raw_bytes(schema, 1, key_bytes, raw::max_bytes(schema.aggs(), 1));
    states.max(raw)
}

/// The least frame bytes, header included, of any writer of `schema`: one row with no string
/// values, at its largest, which no writer can cut. A host sizes the slots frames are written
/// into from it.
pub fn least_bytes(schema: &Schema) -> usize {
    HEADER_BYTES + one_row_bytes(schema, schema.min_stored_key_bytes())
}

/// Whether such a frame fits a payload of `payload` bytes, at most [`MAX_PAYLOAD`].
pub fn fits(
    schema: &Schema,
    payload: usize,
    rows: usize,
    key_bytes: usize,
    sketch_bytes: usize,
) -> bool {
    bytes(schema, rows, key_bytes, sketch_bytes) <= payload
}

/// The most rows a States frame of `schema` holds in `payload` bytes: each with a shortest key
/// and no sketches. A Raw frame may hold more; a reducer decodes a frame in slices of at most
/// this many rows.
pub fn max_rows(schema: &Schema, payload: usize) -> usize {
    let row = 8 * schema.row_words() + keyed_bytes(schema, 1, schema.min_stored_key_bytes())
        - offsets_bytes(schema, 0);
    payload.saturating_sub(HEADER + offsets_bytes(schema, 0)) / row
}

/// The held bytes `row`, whose held states are in `sketches`, adds to a frame: its non-empty
/// held states'.
pub fn row_sketch_bytes(schema: &Schema, row: &[u64], sketches: &[u8]) -> usize {
    agg::held_spans(schema.aggs())
        .filter(|(_, span)| row[span.start] != 0)
        .map(|(kind, span)| agg::held_in(kind, &row[span], sketches).len())
        .sum()
}

/// A frame being filled group by group, in buffers its sender owns: its first rows' key
/// offsets (from 0), keys as the frame's schema stores them, their hashes and rows, and their
/// sketches. The keys [`stage`] is given are stored as `packing` says.
pub struct Staged<'a> {
    pub key_offsets: &'a mut [u32],
    pub keys: &'a mut [u8],
    pub hashes: &'a mut [u64],
    pub rows: &'a mut [u64],
    pub sketches: &'a mut Arena,
    pub packing: &'a Packing,
}

/// Add the group of `key` and its hash, and `row` (its sketches in `sketches`), to `frame`,
/// which holds `n` rows of `schema`, when a frame of one more row still [`fits`] `payload`. The
/// key goes as `schema`'s tables store it. `Ok(false)`, with nothing changed, when it does not.
/// The buffers hold such a frame's most rows, keys and sketches, so whatever fits the frame fits
/// them; `Full` means they do not.
pub fn stage(
    schema: &Schema,
    payload: usize,
    frame: &mut Staged,
    n: usize,
    (key, hash): (&[u8], u64),
    row: &[u64],
    sketches: &[u8],
) -> Result<bool, arena::Full> {
    // A frame's first group puts its key first, whatever slice the workspace held before: a
    // rebuild's decoded slices start where they lie in their block.
    if n == 0 {
        frame.key_offsets[0] = 0;
    }
    let (start, stored) = (frame.key_offsets[n] as usize, schema.packing());
    let end = start + stored.stored_len(frame.packing, key);
    let sketch_bytes = frame.sketches.used() + row_sketch_bytes(schema, row, sketches);
    if !fits(schema, payload, n + 1, end, sketch_bytes) {
        return Ok(false);
    }
    stored.store(frame.packing, key, &mut frame.keys[start..]);
    frame.hashes[n] = hash;
    // `end` is within a payload.
    frame.key_offsets[n + 1] = end as u32;
    let rw = schema.row_words();
    let dst = &mut frame.rows[n * rw..][..rw];
    dst.copy_from_slice(row);
    agg::copy_held(schema.aggs(), dst, sketches, frame.sketches)?;
    Ok(true)
}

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
pub(crate) fn put_words(words: &[u64], out: &mut [u8]) {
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

/// Where a Raw frame of `schema` with room for `rows` has its parts, from the start of its
/// slot: its keys' hashes, their offsets, the keys and the inputs. A frame that holds as many
/// rows has them there too.
pub(crate) fn raw_parts(schema: &Schema, rows: RawRows) -> [usize; 4] {
    let hashes = HEADER_BYTES + HEADER;
    let offsets = hashes + 8 * rows.rows;
    let keys = offsets + offsets_bytes(schema, rows.rows);
    [hashes, offsets, keys, keys + rows.key_bytes]
}

/// The room a Raw frame of `schema` opened in `payload` bytes leaves for rows whose inputs'
/// header is `head` bytes and whose inputs take `row` bytes a row, keys `key_len` bytes on
/// average: as many rows as fit, and the rest for keys. `None` when not one row fits.
pub(crate) fn raw_room(
    schema: &Schema,
    payload: usize,
    head: usize,
    row: usize,
    key_len: usize,
) -> Option<RawRows> {
    let free = payload.checked_sub(HEADER + offsets_bytes(schema, 0) + head)?;
    let row = 8 + offsets_bytes(schema, 1) - offsets_bytes(schema, 0) + row;
    let rows = (free / (row + key_len)).max(1);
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
    let [hashes, offsets, keys, _] = raw_parts(schema, room);
    let (head, bytes) = out.split_at_mut(keys);
    let (head, ends) = head.split_at_mut(offsets);
    let ends = match offsets_bytes(schema, 0) {
        0 => &mut [][..],
        _ => {
            if held.rows == 0 {
                ends[..4].fill(0);
            }
            &mut ends[4 * (held.rows + 1)..][..4 * n]
        }
    };
    let hashes = &mut head[hashes + 8 * held.rows..][..8 * n];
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
    let inputs = raw::compact(&mut out[from[3]..], aggs, room.rows, held.rows);
    let lens = [offsets_bytes(schema, held.rows), held.key_bytes, inputs];
    // Each part moves down, after the one before it, so none is written over before it moves.
    for ((from, to), len) in from[1..].iter().zip(&to[1..]).zip(lens) {
        if from != to {
            out.copy_within(*from..from + len, *to);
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

/// Where a frame's bytes come from, which says how much of its keys [`open`] reads. Ordered
/// least trusted first, so the `min` of two is the origin of a frame made of both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Origin {
    /// From outside this process: a socket from a Durable Object or another process, or bytes
    /// a host wrote into a port. Every key is read and checked.
    Outside,
    /// Written by a task of this process with this module's writers and moved here, not copied
    /// in: the native host's in-process edges. Every length and offset is checked, so nothing
    /// after reads out of the frame, but no key is read. Its producer is this code, in this
    /// address space: a key it wrote wrong is a bug in this code, which the key check could
    /// only report. Such a key splits its group, or a later read of it fails as any bug in safe
    /// Rust does: it cannot read past the frame. The producers' tests open their frames as from
    /// outside, so they still catch one.
    Process,
}

/// Check `payload` as a frame of `schema` from `origin`: whole, but for the keys of a frame
/// this process wrote ([`Origin`]); and say where its parts lie.
pub fn open(payload: &[u8], schema: &Schema, origin: Origin) -> Result<Header, DecodeError> {
    let header = read_header(payload, schema)?;
    check_keys(payload, schema, &header, origin)?;
    match header.kind {
        Kind::States => check_rows(payload, schema, &header),
        Kind::Raw => match raw::check(
            &payload[header.tail.0..header.tail.1],
            header.rows,
            schema.aggs(),
        ) {
            true => Ok(()),
            false => Err(DecodeError::Inputs),
        },
    }?;
    Ok(header)
}

/// Every key's offsets, from 0 to the keys' length and in order, and every key at most the
/// longest; and, where [`open`] reads keys, every key one the schema's tables store: packed
/// ([`check_packed_keys`]), or canonical.
fn check_keys(
    payload: &[u8],
    schema: &Schema,
    header: &Header,
    origin: Origin,
) -> Result<(), DecodeError> {
    let at = match (schema.packing(), header.offsets) {
        (Packing::Fixed(fixed), _) => {
            return check_packed_keys(payload, schema, fixed, header, origin)
        }
        (Packing::Canonical, Some(at)) => at,
        (Packing::Canonical, None) => return Err(DecodeError::Offsets),
    };
    let keys = header.keys(payload);
    let mut offsets = payload[at..header.keys.0]
        .chunks_exact(4)
        .map(|b| le_u32(b, 0) as usize);
    let last = le_u32(payload, header.keys.0 - 4) as usize;
    if offsets.next() != Some(0) || last != keys.len() {
        return Err(DecodeError::Offsets);
    }
    let (longest, reads) = (schema.max_key_bytes(), origin == Origin::Outside);
    let mut start = 0;
    for end in offsets {
        if end < start || end > keys.len() {
            return Err(DecodeError::Offsets);
        }
        let key = &keys[start..end];
        if key.len() > longest || (reads && !is_canonical_key(schema, key)) {
            return Err(DecodeError::Key);
        }
        start = end;
    }
    Ok(())
}

/// Packed keys: each its packing's length, and, where [`open`] reads keys, each the packing of
/// a canonical key ([`packed_key_check`]); with no float part and no part that may be NULL,
/// every key is.
fn check_packed_keys(
    payload: &[u8],
    schema: &Schema,
    fixed: &Fixed,
    header: &Header,
    origin: Origin,
) -> Result<(), DecodeError> {
    let (keys, w) = (header.keys(payload), fixed.key_len());
    if keys.len() != header.rows * w {
        return Err(DecodeError::Offsets);
    }
    if origin == Origin::Process || schema.float_keys() | schema.proofs().nullable_keys == 0 {
        return Ok(());
    }
    match keys
        .chunks_exact(w.max(1))
        .all(packed_key_check(schema, fixed))
    {
        true => Ok(()),
        false => Err(DecodeError::Key),
    }
}

/// The fingerprint a frame of `schema` carries: the schema's, and for keys that pack, the
/// proofs they are packed by, which canonical keys do not depend on.
fn fingerprint(schema: &Schema) -> u64 {
    let proofs = schema.proofs();
    match schema.packing() {
        Packing::Canonical => schema.fingerprint(),
        Packing::Fixed(_) => proofs
            .key_widths
            .iter()
            .copied()
            .chain(proofs.nullable_keys.to_le_bytes())
            .fold(schema.fingerprint(), fnv),
    }
}

/// The header's fields, checked against the schema and the payload's length.
fn read_header(payload: &[u8], schema: &Schema) -> Result<Header, DecodeError> {
    if payload.len() < HEADER {
        return Err(DecodeError::Length);
    }
    let zeros = payload[6..8] == [0, 0] && payload[44..48] == [0; 4];
    let flags = payload[5];
    let kind = match flags {
        0 | RANKED => Kind::States,
        RAW => Kind::Raw,
        _ => return Err(DecodeError::Header),
    };
    if &payload[..4] != MAGIC || payload[4] != VERSION || !zeros {
        return Err(DecodeError::Header);
    }
    if le_u64(payload, 8) != fingerprint(schema) {
        return Err(DecodeError::Schema);
    }
    let count = |at| le_u32(payload, at) as usize;
    let (rows, key_bytes, tail_bytes) = (count(32), count(36), count(40));
    // Each count is below a payload's length, unless the length check below fails anyway: a
    // payload is far shorter than `usize::MAX / 8` of anything.
    let length = match kind {
        Kind::States => bytes(schema, rows, key_bytes, tail_bytes),
        Kind::Raw => raw_bytes(schema, rows, key_bytes, tail_bytes),
    };
    if [rows, key_bytes, tail_bytes]
        .iter()
        .any(|&c| c > payload.len())
        || length != payload.len()
    {
        return Err(DecodeError::Length);
    }
    let hashes = match kind {
        Kind::States => HEADER + 8 * schema.row_words() * rows,
        Kind::Raw => HEADER,
    };
    let offsets = hashes + 8 * rows;
    let keys = offsets + offsets_bytes(schema, rows);
    let tail = keys + key_bytes;
    Ok(Header {
        label: Label {
            limit: le_u32(payload, 16),
            offset: le_u32(payload, 20),
            ranked: flags & RANKED != 0,
        },
        passed_rows: le_u64(payload, 24),
        rows,
        kind,
        hashes,
        offsets: (keys > offsets).then_some(offsets),
        keys: (keys, tail),
        tail: (tail, payload.len()),
    })
}

/// Every row's states: counts the reducer can hold, canonical float MINs and MAXs, and
/// non-empty held states that are valid of their kind and lie end to end in row order.
fn check_rows(payload: &[u8], schema: &Schema, header: &Header) -> Result<(), DecodeError> {
    let rw = schema.row_words();
    let word = |row: usize, w: usize| le_u64(payload, HEADER + 8 * (row * rw + w));
    let sketches = header.sketches(payload);
    let mut at = 0;
    for row in 0..header.rows {
        for (g, span) in agg::spans(schema.aggs()) {
            let count = word(row, span.start);
            if count > MAX_COUNT {
                return Err(DecodeError::State);
            }
            match g {
                Agg::MinFloat | Agg::MaxFloat if count > 0 => {
                    if !agg::is_float_key(word(row, span.start + 1)) {
                        return Err(DecodeError::State);
                    }
                }
                Agg::Sketch | Agg::MinText | Agg::MaxText => {
                    let slot = word(row, span.start + 1);
                    let end = match (count, g.held()) {
                        (0, _) if slot == 0 => at,
                        (_, Some(kind)) if count > 0 => held_end(kind, sketches, slot, at)?,
                        _ => return Err(DecodeError::Sketch),
                    };
                    at = end;
                }
                Agg::Count
                | Agg::SumInt
                | Agg::MinInt
                | Agg::MaxInt
                | Agg::SumFloat
                | Agg::MinFloat
                | Agg::MaxFloat => {}
            }
        }
    }
    match at == sketches.len() {
        true => Ok(()),
        false => Err(DecodeError::Sketch),
    }
}

/// Where the held state at `slot` ends, when it starts at `at` in `sketches` and is a valid
/// one of `kind`.
fn held_end(
    kind: arena::Kind,
    sketches: &[u8],
    slot: u64,
    at: usize,
) -> Result<usize, DecodeError> {
    let range = Slot::from_word(slot).range();
    let fits = range.start == at && range.end <= sketches.len();
    match fits && kind.is_valid(&sketches[range.clone()]) {
        true => Ok(range.end),
        false => Err(DecodeError::Sketch),
    }
}

/// Copy rows `rows` of `payload`, which [`open`] accepted as `header`: their key offsets into
/// the frame's keys ([`Header::keys`]) to `key_offsets`, their keys' hashes to `hashes`, and
/// their states to `out`: a Raw frame's rows as the states of groups of a row each
/// ([`raw::decode`]).
pub fn decode_rows(
    payload: &[u8],
    schema: &Schema,
    header: &Header,
    rows: Range<usize>,
    key_offsets: &mut [u32],
    hashes: &mut [u64],
    out: &mut [u64],
) {
    let rw = schema.row_words();
    let hash_bytes = &payload[header.hashes + 8 * rows.start..][..8 * rows.len()];
    for (h, b) in hashes.iter_mut().zip(hash_bytes.chunks_exact(8)) {
        *h = le_u64(b, 0);
    }
    let key_offsets = &mut key_offsets[..=rows.len()];
    match (header.offsets, schema.packing()) {
        (Some(at), _) => {
            let offsets = &payload[at + 4 * rows.start..][..4 * (rows.len() + 1)];
            for (o, b) in key_offsets.iter_mut().zip(offsets.chunks_exact(4)) {
                *o = le_u32(b, 0);
            }
        }
        (None, Packing::Fixed(fixed)) => {
            for (o, i) in key_offsets.iter_mut().zip(rows.start..) {
                // Within a payload.
                *o = (i * fixed.key_len()) as u32;
            }
        }
        // `open` refuses canonical keys without their offsets.
        (None, Packing::Canonical) => {}
    }
    match header.kind {
        Kind::States => {
            let words = &payload[HEADER + 8 * rw * rows.start..][..8 * rw * rows.len()];
            for (w, b) in out.iter_mut().zip(words.chunks_exact(8)) {
                *w = le_u64(b, 0);
            }
        }
        Kind::Raw => {
            let inputs = &payload[header.tail.0..header.tail.1];
            raw::decode(inputs, header.rows, schema.aggs(), rows, out);
        }
    }
}

/// Whether `schema` has an aggregate with a held state, whose rows add held bytes to a frame.
pub fn has_sketches(schema: &Schema) -> bool {
    schema.aggs().iter().any(|agg| agg.held().is_some())
}

#[cfg(test)]
mod tests;
