//! The partial frame: how a job's rows travel to a reducer, and how a reducer sends its groups
//! on (`docs/native-frames.md`).
//!
//! A frame is a [`Batch`] written out, fixed width and little-endian, after a header:
//!
//! ```text
//! header     "V2PF", version, flags (bit 0: ranked, bit 1: packed keys), 2 zero bytes, the
//!            schema's fingerprint u64, LIMIT u32 (u32::MAX for none), OFFSET u32, passed
//!            rows u64, rows u32, key bytes u32, sketch bytes u32, 4 zero bytes
//! rows       rows × row_words u64, as `agg` lays them out; a sketch's slot is its place in
//!            the frame's sketch bytes, and 0 when its state is empty
//! hashes     rows × u64, each key's hash (`key::hash`), so that no reducer hashes a key again
//! key_offs   (rows + 1) × u32, from 0 to the key bytes
//! keys       canonical keys (`key.rs`), or with bit 1 the keys as the schema's tables store
//!            them (`pack.rs`): a combiner's table sends its keys as they lie, and a reducer
//!            stores them so, neither packing nor unpacking them
//! sketches   the non-empty sketches, row by row, end to end
//! ```
//!
//! Nothing is compressed, in process or between Durable Objects: in process a frame is copied
//! once. [`open`] checks a frame whole, once, so that everything after reads it without
//! checks: every key is canonical or packs a canonical key, every state one the reducer can
//! hold, and every sketch valid and in its place. Hashes are not checked: that would cost the
//! hashing they save. A wrong one splits its key's group in two, and harms nothing else.

use core::ops::Range;

use crate::agg::{self, Agg, MAX_COUNT};
use crate::bytes::{le_u32, le_u64};
use crate::key;
use crate::pack::{Fixed, Packing, CANONICAL, MAX_FIXED};
use crate::schema::{are_integer_keys, fnv, is_canonical_key, Schema};
use crate::sketch::{self, Arena, Slot};
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_PAYLOAD};
use crate::table::{Batch, KeyForm};

const MAGIC: &[u8; 4] = b"V2PF";
const VERSION: u8 = 2;
const RANKED: u8 = 1;
const PACKED: u8 = 2;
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

/// A frame [`open`] has checked, and where its parts lie in its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub label: Label,
    pub passed_rows: u64,
    pub rows: usize,
    /// How its keys are written: canonical, or as the schema's tables store them.
    pub(crate) form: KeyForm,
    hashes: usize,
    offsets: usize,
    keys: (usize, usize),
    sketches: (usize, usize),
}

impl Header {
    /// The frame's keys, which its key offsets index.
    pub fn keys<'a>(&self, payload: &'a [u8]) -> &'a [u8] {
        &payload[self.keys.0..self.keys.1]
    }

    /// The frame's sketches, where its rows' sketch slots point.
    pub fn sketches<'a>(&self, payload: &'a [u8]) -> &'a [u8] {
        &payload[self.sketches.0..self.sketches.1]
    }

    /// How the frame's keys are stored: [`CANONICAL`], or as `schema`'s tables store them.
    pub fn packing<'s>(&self, schema: &'s Schema) -> &'s Packing {
        match self.form {
            KeyForm::Canonical => &CANONICAL,
            KeyForm::Stored => schema.packing(),
        }
    }
}

/// Why [`open`] rejected a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Not a frame of this version: its magic, version, flags or zero bytes, or packed keys
    /// for a schema whose tables keep them canonical.
    Header,
    /// A frame of another schema.
    Schema,
    /// The payload is not as long as its header's counts make it.
    Length,
    /// Key offsets that do not start at 0, decrease, or do not end at the key bytes.
    Offsets,
    /// A key that is not a canonical key of the schema, or longer than any group's, or packed,
    /// one that does not pack a canonical key.
    Key,
    /// A state the reducer cannot hold: a count past [`MAX_COUNT`], or a float MIN or MAX
    /// that is not canonical.
    State,
    /// A sketch that is not a valid one, or sketches that do not lie end to end in row order.
    Sketch,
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

/// The payload bytes of a frame of `rows` rows of `schema`, with `key_bytes` of keys and
/// `sketch_bytes` of sketches.
pub fn bytes(schema: &Schema, rows: usize, key_bytes: usize, sketch_bytes: usize) -> usize {
    HEADER + rows * 8 * (schema.row_words() + 1) + 4 * (rows + 1) + key_bytes + sketch_bytes
}

/// The least frame bytes, header included, of any writer of `schema`: one group with no string
/// values and its sketches at their largest, which no writer can cut. A host sizes the slots
/// frames are written into from it.
pub fn least_bytes(schema: &Schema) -> usize {
    HEADER_BYTES + bytes(schema, 1, schema.key_fixed(), schema.max_sketch_bytes())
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

/// The most rows a frame of `schema` holds in `payload` bytes: each with a shortest key and no
/// sketches.
pub fn max_rows(schema: &Schema, payload: usize) -> usize {
    let row = 8 * (schema.row_words() + 1) + 4 + schema.key_fixed();
    payload.saturating_sub(HEADER + 4) / row
}

/// The sketch bytes `row`, whose sketches are in `sketches`, adds to a frame: its non-empty
/// sketches'.
pub fn row_sketch_bytes(schema: &Schema, row: &[u64], sketches: &[u8]) -> usize {
    sketch_spans(schema.aggs())
        .filter(|span| row[span.start] != 0)
        .map(|span| agg::sketch_in(&row[span], sketches).len())
        .sum()
}

/// A frame being filled group by group, in buffers its sender owns: its first rows' key
/// offsets (from 0), canonical keys, their hashes and rows, and their sketches. The keys
/// [`stage`] is given are stored as `packing` says.
pub struct Staged<'a> {
    pub key_offsets: &'a mut [u32],
    pub keys: &'a mut [u8],
    pub hashes: &'a mut [u64],
    pub rows: &'a mut [u64],
    pub sketches: &'a mut Arena,
    pub packing: &'a Packing,
}

/// Add the group `key`, `row` (its sketches in `sketches`) to `frame`, which holds `n` rows of
/// `schema`, when a frame of one more row still [`fits`] `payload`. The key is hashed here,
/// from its canonical bytes: a staged key comes from a spill run, which keeps no hash. `Ok(false)`, with nothing
/// changed, when it does not. The buffers hold such a frame's most rows, keys and sketches, so
/// whatever fits the frame fits them; `Full` means they do not.
pub fn stage(
    schema: &Schema,
    payload: usize,
    frame: &mut Staged,
    n: usize,
    key: &[u8],
    row: &[u64],
    sketches: &[u8],
) -> Result<bool, sketch::Full> {
    // A frame's first group puts its key first, whatever slice the workspace held before: a
    // rebuild's decoded slices start where they lie in their block.
    if n == 0 {
        frame.key_offsets[0] = 0;
    }
    let start = frame.key_offsets[n] as usize;
    let end = start + frame.packing.canonical_len(key);
    let sketch_bytes = frame.sketches.used() + row_sketch_bytes(schema, row, sketches);
    if !fits(schema, payload, n + 1, end, sketch_bytes) {
        return Ok(false);
    }
    frame.packing.unpack_into(key, &mut frame.keys[start..]);
    frame.hashes[n] = key::hash(&frame.keys[start..end]);
    // `end` is within a payload.
    frame.key_offsets[n + 1] = end as u32;
    let rw = schema.row_words();
    let dst = &mut frame.rows[n * rw..][..rw];
    dst.copy_from_slice(row);
    agg::copy_sketches(schema.aggs(), dst, sketches, frame.sketches)?;
    Ok(true)
}

/// The groups a frame is written from, in frame order: a [`Batch`], or a sender's own store
/// of them read in place, so a frame is encoded straight from where its groups live.
pub trait Rows {
    /// How many groups.
    fn count(&self) -> usize;
    /// Group `i`'s key, stored as [`Rows::packing`] says.
    fn key(&self, i: usize) -> &[u8];
    /// Group `i`'s key's hash ([`key::hash`]).
    fn hash(&self, i: usize) -> u64;
    /// How the keys are stored: canonical unless the source packs them.
    fn packing(&self) -> &Packing {
        &CANONICAL
    }
    /// Group `i`'s states, `words` of them, and the bytes their sketch slots point into: read
    /// where they lie, or written into the source's own scratch.
    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]);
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
}

/// How many of `rows`, from the first, one frame of `schema` holds in `payload` bytes: the
/// layout a frame is then written to, decided before any byte is.
pub fn fitting(schema: &Schema, payload: usize, rows: &mut impl Rows) -> usize {
    let (sketched, rw) = (has_sketches(schema), schema.row_words());
    let (mut keys, mut sketches) = (0, 0);
    for n in 0..rows.count() {
        keys += rows.key(n).len();
        if sketched {
            let (row, arena) = rows.row(n, rw);
            sketches += row_sketch_bytes(schema, row, arena);
        }
        if !fits(schema, payload, n + 1, keys, sketches) {
            return n;
        }
    }
    rows.count()
}

/// Write `rows`, groups of `schema` that [`fits`] one frame, as a Partial frame at the start of
/// `out`, and return its length. Keys go as `rows` store them: packed ones only as the
/// schema's tables pack them, which is how the frame's reader stores them.
pub fn encode(
    out: &mut [u8],
    schema: &Schema,
    label: Label,
    passed: u64,
    mut rows: impl Rows,
) -> usize {
    let (n, rw) = (rows.count(), schema.row_words());
    let form = match rows.packing() {
        Packing::Canonical => KeyForm::Canonical,
        packing => {
            assert_eq!(
                packing,
                schema.packing(),
                "keys packed another way than the schema's"
            );
            KeyForm::Stored
        }
    };
    let key_len = (0..n).map(|i| rows.key(i).len()).sum();
    // Read only for sketches: a row written into scratch is then written once.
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
    p[..4].copy_from_slice(MAGIC);
    p[4] = VERSION;
    let packed = match form {
        KeyForm::Canonical => 0,
        KeyForm::Stored => PACKED,
    };
    p[5] = if label.ranked { RANKED } else { 0 } | packed;
    p[6..8].fill(0);
    p[8..16].copy_from_slice(&fingerprint(schema, form).to_le_bytes());
    p[16..20].copy_from_slice(&label.limit.to_le_bytes());
    p[20..24].copy_from_slice(&label.offset.to_le_bytes());
    p[24..32].copy_from_slice(&passed.to_le_bytes());
    for (at, value) in [(32, n), (36, key_len), (40, sketch_bytes)] {
        // Within a payload, so each fits a `u32`.
        p[at..at + 4].copy_from_slice(&(value as u32).to_le_bytes());
    }
    p[44..48].fill(0);
    let (row_bytes, rest) = p[HEADER..].split_at_mut(8 * rw * n);
    let (hash_bytes, rest) = rest.split_at_mut(8 * n);
    let (offset_bytes, rest) = rest.split_at_mut(4 * (n + 1));
    for (i, h) in hash_bytes.chunks_exact_mut(8).enumerate() {
        h.copy_from_slice(&rows.hash(i).to_le_bytes());
    }
    let (key_bytes, sketch_out) = rest.split_at_mut(key_len);
    let mut end = 0;
    offset_bytes[..4].fill(0);
    for (i, o) in offset_bytes[4..].chunks_exact_mut(4).enumerate() {
        let key = rows.key(i);
        key_bytes[end..end + key.len()].copy_from_slice(key);
        end += key.len();
        // Within a payload.
        o.copy_from_slice(&(end as u32).to_le_bytes());
    }
    let mut at = 0;
    let mut words = row_bytes.chunks_exact_mut(8);
    for i in 0..n {
        let (row, sketches) = rows.row(i, rw);
        for (g, span) in agg::spans(schema.aggs()) {
            let w = &row[span];
            let sketch_words;
            let state = match (g, w[0]) {
                (Agg::Sketch, 0) => &[0, 0][..],
                // Its count, then its slot in this frame, after the sketches before it.
                (Agg::Sketch, count) => {
                    let sketch = agg::sketch_in(w, sketches);
                    let slot = Slot::of(at..at + sketch.len());
                    sketch_out[slot.range()].copy_from_slice(sketch);
                    at += sketch.len();
                    sketch_words = [count, slot.word()];
                    &sketch_words[..]
                }
                _ => w,
            };
            // `state` first: zipping stops on it without taking another output word.
            for (word, out) in state.iter().zip(words.by_ref()) {
                out.copy_from_slice(&word.to_le_bytes());
            }
        }
    }
    write_header(out, FrameKind::Partial, len);
    HEADER_BYTES + len
}

/// Check `payload` whole as a frame of `schema`, and say where its parts lie.
pub fn open(payload: &[u8], schema: &Schema) -> Result<Header, DecodeError> {
    let header = read_header(payload, schema)?;
    check_keys(payload, schema, &header)?;
    check_rows(payload, schema, &header)?;
    Ok(header)
}

/// Every key's offsets, from 0 to the keys' length and in order, and every key canonical and
/// at most the longest. Integer keys with no NULL part, at offsets a key's width apart, are
/// canonical as a whole; any other frame is checked key by key, which finds its fault.
fn check_keys(payload: &[u8], schema: &Schema, header: &Header) -> Result<(), DecodeError> {
    if let Packing::Fixed(fixed) = header.packing(schema) {
        return check_packed_keys(payload, schema, fixed, header);
    }
    let keys = header.keys(payload);
    let mut offsets = payload[header.offsets..header.keys.0]
        .chunks_exact(4)
        .map(|b| le_u32(b, 0) as usize);
    let last = le_u32(payload, header.keys.0 - 4) as usize;
    if offsets.next() != Some(0) || last != keys.len() {
        return Err(DecodeError::Offsets);
    }
    let w = schema.key_fixed();
    let regular = offsets
        .clone()
        .enumerate()
        .all(|(i, end)| end == (i + 1) * w);
    if regular && are_integer_keys(schema, keys) {
        return Ok(());
    }
    let longest = schema.max_key_bytes();
    let mut start = 0;
    for end in offsets {
        if end < start || end > keys.len() {
            return Err(DecodeError::Offsets);
        }
        let key = &keys[start..end];
        if key.len() > longest || !is_canonical_key(schema, key) {
            return Err(DecodeError::Key);
        }
        start = end;
    }
    Ok(())
}

/// Packed keys: each its packing's length, and each the packing of a canonical key. A key
/// whose dropped bytes its kept ones give packs the key it unpacks to, so it is one when that
/// key is canonical; with no float part and no part that may be NULL, every key is.
fn check_packed_keys(
    payload: &[u8],
    schema: &Schema,
    fixed: &Fixed,
    header: &Header,
) -> Result<(), DecodeError> {
    let (keys, w) = (header.keys(payload), fixed.key_len());
    let offsets = payload[header.offsets..header.keys.0].chunks_exact(4);
    if keys.len() != header.rows * w
        || offsets
            .enumerate()
            .any(|(i, b)| le_u32(b, 0) as usize != i * w)
    {
        return Err(DecodeError::Offsets);
    }
    if schema.float_keys() | schema.proofs().nullable_keys == 0 {
        return Ok(());
    }
    let (packing, mut canonical) = (header.packing(schema), [0; MAX_FIXED]);
    match keys
        .chunks_exact(w.max(1))
        .all(|key| is_canonical_key(schema, packing.unpack(key, &mut canonical)))
    {
        true => Ok(()),
        false => Err(DecodeError::Key),
    }
}

/// The fingerprint a frame of `schema` carries: the schema's, and for keys in `form`
/// [`KeyForm::Stored`] the proofs they were packed by, which canonical keys do not depend on.
fn fingerprint(schema: &Schema, form: KeyForm) -> u64 {
    let proofs = schema.proofs();
    match form {
        KeyForm::Canonical => schema.fingerprint(),
        KeyForm::Stored => proofs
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
    let form = match flags & PACKED {
        0 => KeyForm::Canonical,
        _ => KeyForm::Stored,
    };
    let packs = matches!(schema.packing(), Packing::Fixed(_));
    if &payload[..4] != MAGIC
        || payload[4] != VERSION
        || flags & !(RANKED | PACKED) != 0
        || (form == KeyForm::Stored && !packs)
        || !zeros
    {
        return Err(DecodeError::Header);
    }
    if le_u64(payload, 8) != fingerprint(schema, form) {
        return Err(DecodeError::Schema);
    }
    let count = |at| le_u32(payload, at) as usize;
    let (rows, key_bytes, sketch_bytes) = (count(32), count(36), count(40));
    // Each count is below a payload's length, unless the length check below fails anyway: a
    // payload is far shorter than `usize::MAX / 8` of anything.
    if [rows, key_bytes, sketch_bytes]
        .iter()
        .any(|&c| c > payload.len())
        || bytes(schema, rows, key_bytes, sketch_bytes) != payload.len()
    {
        return Err(DecodeError::Length);
    }
    let hashes = HEADER + 8 * schema.row_words() * rows;
    let offsets = hashes + 8 * rows;
    let keys = offsets + 4 * (rows + 1);
    let sketches = keys + key_bytes;
    Ok(Header {
        label: Label {
            limit: le_u32(payload, 16),
            offset: le_u32(payload, 20),
            ranked: flags & RANKED != 0,
        },
        passed_rows: le_u64(payload, 24),
        rows,
        form,
        hashes,
        offsets,
        keys: (keys, sketches),
        sketches: (sketches, payload.len()),
    })
}

/// Every row's states: counts the reducer can hold, canonical float MINs and MAXs, and
/// non-empty sketches that are valid and lie end to end in row order.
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
                Agg::Sketch => {
                    let slot = word(row, span.start + 1);
                    let end = match count {
                        0 if slot == 0 => at,
                        0 => return Err(DecodeError::Sketch),
                        _ => sketch_end(sketches, slot, at)?,
                    };
                    at = end;
                }
                _ => {}
            }
        }
    }
    match at == sketches.len() {
        true => Ok(()),
        false => Err(DecodeError::Sketch),
    }
}

/// Where the sketch at `slot` ends, when it starts at `at` in `sketches` and is valid.
fn sketch_end(sketches: &[u8], slot: u64, at: usize) -> Result<usize, DecodeError> {
    let range = Slot::from_word(slot).range();
    let fits = range.start == at && range.end <= sketches.len();
    match fits && sketch::is_valid(&sketches[range.clone()]) {
        true => Ok(range.end),
        false => Err(DecodeError::Sketch),
    }
}

/// Copy rows `rows` of `payload`, which [`open`] accepted as `header`: their key offsets into
/// the frame's keys ([`Header::keys`]) to `key_offsets`, their keys' hashes to `hashes`, and
/// their words to `out`.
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
    let offsets = &payload[header.offsets + 4 * rows.start..][..4 * (rows.len() + 1)];
    for (o, b) in key_offsets.iter_mut().zip(offsets.chunks_exact(4)) {
        *o = le_u32(b, 0);
    }
    let words = &payload[HEADER + 8 * rw * rows.start..][..8 * rw * rows.len()];
    for (w, b) in out.iter_mut().zip(words.chunks_exact(8)) {
        *w = le_u64(b, 0);
    }
}

/// Whether `schema` has a sketch aggregate, whose rows add sketch bytes to a frame.
pub fn has_sketches(schema: &Schema) -> bool {
    schema.aggs().contains(&Agg::Sketch)
}

/// The word spans of a row's sketch states.
fn sketch_spans(aggs: &[Agg]) -> impl Iterator<Item = Range<usize>> + '_ {
    agg::spans(aggs).filter_map(|(g, span)| (g == Agg::Sketch).then_some(span))
}

#[cfg(test)]
mod tests;
