//! A row's key of a schema: hashing, checking, reading and writing it.

use super::{parts_mask, KeyKind, Schema};
use crate::agg;
use crate::key;
use crate::pack::{Fixed, Packing};

/// The hash of `key`, a row's key of `schema` as its tables store it ([`Schema::packing`]): its
/// segments' values folded in order ([`key::Fold`]).
pub fn key_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, schema.packing(), key, 2).finish()
}

/// The hash of `key`, a row's canonical key of `schema` ([`put_key`]): the one it has stored
/// ([`key_hash`]).
#[cfg(feature = "test-support")]
pub fn canonical_key_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, &crate::pack::CANONICAL, key, 2).finish()
}

/// For pairs, the hash of a row's group, `key` as the tables store it: its key's fold stopped
/// after the group's segment, the hash the group's key has in [`Schema::output`]. A group's own
/// key's, otherwise.
pub(crate) fn group_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, schema.packing(), key, 1).finish()
}

/// The fold of `key`'s first `segments` segments, `key` stored as `packing` says.
pub(super) fn fold(schema: &Schema, packing: &Packing, key: &[u8], segments: usize) -> key::Fold {
    match packing {
        Packing::Fixed(fixed) => fixed.fold(key::Fold::START, key, segments),
        Packing::Canonical => {
            let (mut fold, mut at) = (key::Fold::START, 0);
            for (layout, _) in &schema.segments()[..segments] {
                let len;
                (fold, len) = layout.fold(fold, &key[at..]);
                at += len;
            }
            fold
        }
    }
}

/// Write at the start of `key` the key whose every part is NULL, and return its length: none for
/// an ungrouped group, a NULL value's for an ungrouped pair.
pub fn null_key(schema: &Schema, key: &mut [u8]) -> usize {
    let mut at = 0;
    for (layout, parts) in schema
        .segments()
        .iter()
        .filter(|(_, parts)| !parts.is_empty())
    {
        let segment = &mut key[at..][..layout.fixed()];
        segment.fill(0);
        key::put_mask(segment, ((1u64 << parts.len()) - 1) as u32);
        at += segment.len();
    }
    at
}

/// Whether `key` is a row's key as [`put_key`] writes it: a whole canonical key per segment and
/// nothing after, no NULL bit past a segment's parts, NULL parts zero or empty, and floats
/// canonical.
pub(crate) fn is_canonical_key(schema: &Schema, key: &[u8]) -> bool {
    let mut at = 0;
    for (layout, parts) in schema.segments() {
        let Some(len) = layout.checked_len(&key[at..]) else {
            return false;
        };
        let segment = &key[at..at + len];
        at += len;
        if parts.is_empty() {
            continue;
        }
        let mask = key::mask(segment);
        if u64::from(mask) >> parts.len() != 0 {
            return false;
        }
        let (mut q, mut j) = (0, 0);
        for (bit, part) in parts.enumerate() {
            let null = (mask >> bit) & 1 == 1;
            let ok = match schema.key_kind(part) {
                KeyKind::String => {
                    j += 1;
                    !null || layout.string(segment, j - 1).is_empty()
                }
                kind @ (KeyKind::Int | KeyKind::Float) => {
                    let word = layout.numeric(segment, q);
                    q += 1;
                    match (null, kind == KeyKind::Float) {
                        (true, _) => word == 0,
                        (false, true) => agg::canonical(f64::from_bits(word)).to_bits() == word,
                        (false, false) => true,
                    }
                }
            };
            if !ok {
                return false;
            }
        }
    }
    at == key.len()
}

/// Whether a key packed by `fixed`, the schema's packing, is the packing of a canonical key,
/// checked on its fields with no key unpacked. A field holds its canonical word's low bytes
/// and the rest follow from them, so only what [`is_canonical_key`] checks of a word can fail:
/// a mask bit past its segment's parts, a NULL part's word not zero, a float not canonical.
pub(crate) fn packed_key_check<'a>(
    schema: &'a Schema,
    fixed: &'a Fixed,
) -> impl Fn(&[u8]) -> bool + 'a {
    let segments = schema.segments();
    move |key| {
        for (s, (_, parts)) in segments.iter().enumerate() {
            if parts.is_empty() {
                continue;
            }
            let mask = fixed.field(key, fixed.mask_field(s));
            let floats = (schema.float_keys >> parts.start) & parts_mask(parts.len());
            if mask >> parts.len() != 0 {
                return false;
            }
            // A part neither NULL nor a float holds any word.
            let checked = mask | u64::from(floats);
            for bit in (0..parts.len()).filter(|bit| checked >> bit & 1 == 1) {
                let word = fixed.field(key, fixed.part_field(s, bit));
                let ok = match mask >> bit & 1 == 1 {
                    true => word == 0,
                    false => agg::canonical(f64::from_bits(word)).to_bits() == word,
                };
                if !ok {
                    return false;
                }
            }
        }
        true
    }
}

/// The parts of `key`, a row's key of `schema` that a frame's check accepted, in order: what
/// [`put_key`] wrote, floats canonical.
pub fn read_key<'k>(schema: &'k Schema, key: &'k [u8]) -> impl Iterator<Item = Part<'k>> + 'k {
    let value_at = schema.pair_value_at(key).unwrap_or(key.len());
    let [group, value] = schema.segments();
    let segments = [(group, &key[..value_at]), (value, &key[value_at..])];
    segments
        .into_iter()
        .flat_map(move |((layout, parts), segment)| {
            let mask = if parts.is_empty() {
                0
            } else {
                key::mask(segment)
            };
            let (mut q, mut j) = (0, 0);
            parts.enumerate().map(move |(bit, part)| {
                let null = (mask >> bit) & 1 == 1;
                match schema.key_kind(part) {
                    KeyKind::String => {
                        j += 1;
                        match null {
                            true => Part::Null,
                            false => Part::Bytes(layout.string(segment, j - 1)),
                        }
                    }
                    kind @ (KeyKind::Int | KeyKind::Float) => {
                        q += 1;
                        let word = layout.numeric(segment, q - 1);
                        match (null, kind == KeyKind::Float) {
                            (true, _) => Part::Null,
                            (false, true) => Part::Float(f64::from_bits(word)),
                            (false, false) => Part::Int(word as i64),
                        }
                    }
                }
            })
        })
}

/// One key part's value, as [`put_key`] writes it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Part<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
}

/// Why [`put_key`] wrote no key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyError {
    /// Not one part for each of the schema's key parts.
    Parts,
    /// A part's value is not of the part's type: an integer for a float part, say.
    Type(usize),
    /// The key is longer than [`Schema::max_key_bytes`]: no frame could hold its group.
    TooLong,
}

/// The length of the key `parts` make in `schema`: its fixed bytes and its string values'.
pub fn key_len(schema: &Schema, parts: &[Part]) -> usize {
    let strings = parts
        .iter()
        .enumerate()
        .filter(|&(p, _)| schema.is_string(p));
    strings.fold(schema.key_fixed(), |sum, (_, part)| match part {
        Part::Bytes(b) => sum.saturating_add(b.len()),
        _ => sum,
    })
}

/// Write `parts`, a value for each key part, as `schema`'s key at the start of `key`, which
/// holds [`Schema::max_key_bytes`], and return its length. Floats are written canonical, so
/// equal values make equal keys whoever writes them.
pub fn put_key(schema: &Schema, parts: &[Part], key: &mut [u8]) -> Result<usize, KeyError> {
    if parts.len() != schema.key_parts {
        return Err(KeyError::Parts);
    }
    if key_len(schema, parts) > schema.max_key_bytes() {
        return Err(KeyError::TooLong);
    }
    let mut at = 0;
    for (layout, range) in schema.segments() {
        if range.is_empty() {
            continue;
        }
        let segment = &mut key[at..];
        let mut mask = 0u32;
        let mut q = 0;
        for (bit, p) in range.clone().enumerate() {
            let word = match (parts[p], schema.key_kind(p)) {
                (Part::Null, kind) => {
                    mask |= 1 << bit;
                    match kind {
                        KeyKind::String => continue,
                        KeyKind::Int | KeyKind::Float => 0,
                    }
                }
                (Part::Bytes(_), KeyKind::String) => continue,
                (Part::Int(v), KeyKind::Int) => v as u64,
                (Part::Float(v), KeyKind::Float) => agg::canonical(v).to_bits(),
                (Part::Int(_) | Part::Float(_) | Part::Bytes(_), _) => {
                    return Err(KeyError::Type(p))
                }
            };
            layout.put_numeric(segment, q, word);
            q += 1;
        }
        key::put_mask(segment, mask);
        let values = range
            .filter(|&p| schema.is_string(p))
            .map(|p| match parts[p] {
                Part::Bytes(b) => b,
                _ => &[],
            });
        at += layout.put_strings(segment, values);
    }
    Ok(at)
}
