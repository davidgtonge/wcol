//! Reading frames: [`open`] checks one whole, once, and [`decode_rows`] reads a Raw frame's rows
//! as states.

use core::ops::Range;

use super::{
    bytes, offsets_bytes, raw_bytes, DecodeError, Header, Kind, Label, HEADER, MAGIC, RANKED, RAW,
    VERSION,
};
use crate::agg::{self, Agg, MAX_COUNT};
use crate::arena::{self, Slot};
use crate::bytes::{le_u32, le_u64};
use crate::pack::{Fixed, Packing};
use crate::raw;
use crate::schema::{fnv, is_canonical_key, packed_key_check, Schema};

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
pub(super) fn fingerprint(schema: &Schema) -> u64 {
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
    // Counts first, each against what the payload has room for, a row taking at least its
    // hash and, with states, their words: the length they add up to is then a few payloads'
    // at most. Summed unchecked, a count near `u32::MAX` overflows a 32-bit `usize`.
    let row = match kind {
        Kind::States => 8 * (schema.row_words() + 1),
        Kind::Raw => 8,
    };
    if rows > payload.len() / row || key_bytes.max(tail_bytes) > payload.len() {
        return Err(DecodeError::Length);
    }
    let length = match kind {
        Kind::States => bytes(schema, rows, key_bytes, tail_bytes),
        Kind::Raw => raw_bytes(schema, rows, key_bytes, tail_bytes),
    };
    if length != payload.len() {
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
    let max_text = schema.max_text();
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
                        (_, Some(kind)) if count > 0 => {
                            held_end(kind, max_text, sketches, slot, at)?
                        }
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
                | Agg::MaxFloat
                | Agg::Codeviation => {}
            }
        }
    }
    match at == sketches.len() {
        true => Ok(()),
        false => Err(DecodeError::Sketch),
    }
}

/// Where the held state at `slot` ends, when it starts at `at` in `sketches` and is a valid
/// one of `kind`, a text's value at most `max_text` bytes.
fn held_end(
    kind: arena::Kind,
    max_text: usize,
    sketches: &[u8],
    slot: u64,
    at: usize,
) -> Result<usize, DecodeError> {
    let slot = Slot::from_word(slot);
    let (rest, len) = (&sketches[at..], slot.capacity());
    // Its length against what is left, not its end against the whole: a frame's length near
    // `u32::MAX` added to its start overflows a 32-bit `usize`.
    let fits = len <= rest.len() && (kind != arena::Kind::Text || len <= arena::HEAD + max_text);
    match slot.start() == at && fits && kind.is_valid(&rest[..len]) {
        true => Ok(at + len),
        false => Err(DecodeError::Sketch),
    }
}

/// Where [`decode_rows`] copies `n` rows, each part with room for them at least: named, so
/// that no caller passes its hashes for its states, both words.
pub struct RowsOut<'a> {
    /// The rows' key offsets into the frame's keys ([`Header::keys`]) and the last's end,
    /// `n + 1`.
    pub key_offsets: &'a mut [u32],
    /// Their keys' hashes, `n`.
    pub hashes: &'a mut [u64],
    /// Their states, [`Schema::row_words`] each.
    pub states: &'a mut [u64],
}

/// Copy rows `rows` of `payload`, which [`open`] accepted as `header`, to `out`: a Raw frame's
/// rows as the states of groups of a row each ([`raw::decode`]).
pub fn decode_rows(
    payload: &[u8],
    schema: &Schema,
    header: &Header,
    rows: Range<usize>,
    out: RowsOut,
) {
    let RowsOut {
        key_offsets,
        hashes,
        states: out,
    } = out;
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
