//! The partial frame: how a job's rows travel to a reducer, and how a reducer sends its groups
//! on (`docs/native-frames.md`).
//!
//! A frame is of one of two kinds, fixed width and little-endian after a header. A States frame
//! is a [`crate::table::Batch`] written out: a table's groups, as a scan's combiner flushes them
//! or a reducer outputs them. A Raw frame is a forwarding scan's rows, its aggregates' inputs
//! sent as the scan's columns hold them ([`crate::raw`]).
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

use crate::agg;
use crate::pack::Packing;
use crate::raw;
use crate::schema::Schema;
use crate::stream::HEADER_BYTES;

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
    /// A state the reducer cannot hold: a count past [`agg::MAX_COUNT`], or a float MIN or MAX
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

/// Whether such a frame fits a payload of `payload` bytes, at most
/// [`crate::stream::MAX_PAYLOAD`].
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

mod encode;
mod open;

pub(crate) use encode::{
    close_raw, put_keyed, put_raw_keys, raw_parts, raw_room, RawRows, RawSizes,
};
pub use encode::{encode, fitting, Rows};
pub use open::{decode_rows, has_sketches, open, Origin, RowsOut};

#[cfg(test)]
mod tests;
