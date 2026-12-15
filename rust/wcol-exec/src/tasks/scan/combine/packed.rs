//! A segment's keys for a schema whose keys pack ([`Packing::Fixed`]), a key part at a time:
//! which kept rows start a run of one key ([`mark_runs`]), then each new key's packed bytes
//! and its hash, folded value by value as every other form of the key is ([`write_keys`]).
//!
//! A value's word is the canonical key's: an integer, a float's canonical bits, a text value's
//! hash where the plan keys text by it, or 0 for NULL.
//!
//! [`Packing::Fixed`]: wcol_aggregate::pack::Packing::Fixed

use core::ops::Range;

use wcol_aggregate::agg::canonical;
use wcol_aggregate::pack::Fixed;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::Fold;
use wcol_data::{utf8_span, Entry, EntryKind, FloatValues, IntValues, WcolColumn};

use super::{Columns, KeptRows};
use crate::program::aggregates::text_hash;

/// Why a segment's new keys were not written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    /// A value past its part's proven width, or NULL where the plan proved none: a broken
    /// proof.
    Unproven,
    /// Key part `p`'s column holds values of another type than the part.
    Type(usize),
}

/// Mark in `starts` each kept row of `rows` that starts a run of one key: the first, and each
/// whose key parts' values differ from the kept row's before it, NULL equal to NULL and floats
/// by their canonical values. Dictionary ids are compared, not their values, so two ids of one
/// value start two runs: the table groups them.
pub(super) fn mark_runs(
    starts: &mut [u32],
    kept: &[u32],
    rows: Range<usize>,
    columns: Columns<'_, '_>,
    parts: usize,
) {
    starts[rows.start >> 5..rows.end.div_ceil(32)].fill(0);
    let Some(first) = KeptRows::new(kept, rows.clone()).next(kept) else {
        return;
    };
    starts[first >> 5] |= 1 << (first & 31);
    for k in 0..parts {
        let rows = rows.clone();
        match *columns.key(k) {
            WcolColumn::I64 { values, nulls, .. } => match values {
                IntValues::I64(v) => changes(starts, kept, rows, nulls, |r| v[r]),
                IntValues::I32(v) => changes(starts, kept, rows, nulls, |r| v[r]),
                IntValues::Bools(v) => changes(starts, kept, rows, nulls, |r| v[r]),
            },
            WcolColumn::F64 { values, nulls, .. } => match values {
                FloatValues::F64(v) => {
                    changes(starts, kept, rows, nulls, |r| canonical(v[r]).to_bits())
                }
                FloatValues::F32(v) => changes(starts, kept, rows, nulls, |r| {
                    canonical(f64::from(v[r])).to_bits()
                }),
            },
            WcolColumn::DictId { ids, nulls, .. } => changes(starts, kept, rows, nulls, |r| ids[r]),
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls,
                ..
            } => changes(starts, kept, rows, nulls, |r| {
                utf8_span(offsets, lengths, bytes, r)
            }),
        }
    }
}

/// Set the bit of each kept row of `rows` past the first whose value differs from the kept
/// row's before it: `value` of the row, or NULL where `nulls` says so.
fn changes<T: PartialEq>(
    starts: &mut [u32],
    kept: &[u32],
    rows: Range<usize>,
    nulls: &[u8],
    value: impl Fn(usize) -> T,
) {
    let value = |r: usize| (nulls[r] != 0).then(|| value(r));
    let mut at = KeptRows::new(kept, rows);
    let Some(first) = at.next(kept) else {
        return;
    };
    let mut last = value(first);
    while let Some(row) = at.next(kept) {
        let v = value(row);
        starts[row >> 5] |= u32::from(v != last) << (row & 31);
        last = v;
    }
}

/// The new keys' scratch: each one's row, its segment's NULL mask, and its hash's fold so far.
pub(super) struct Scratch<'a> {
    pub heads: &'a [u32],
    pub masks: &'a mut [u32],
    pub folds: &'a mut [Fold],
}

/// Write the keys of the rows `scratch.heads`, one key each, as `fixed` packs `schema`'s keys,
/// one after another in `keys`, and each one's hash into `hashes`: segment by segment, its
/// mask, then a key part at a time, each value folded into its key's hash and put in its
/// field. `hashed` keys text by its hash.
pub(super) fn write_keys(
    schema: &Schema,
    fixed: &Fixed,
    columns: Columns<'_, '_>,
    hashed: bool,
    scratch: Scratch<'_>,
    keys: &mut [u8],
    hashes: &mut [u64],
) -> Result<(), Fault> {
    let Scratch {
        heads,
        masks,
        folds,
    } = scratch;
    let len = fixed.key_len();
    folds.fill(Fold::START);
    let (mut field, mut fits) = (0, true);
    for (_, parts) in schema.segments() {
        if parts.is_empty() {
            continue;
        }
        masks.fill(0);
        for (bit, p) in parts.clone().enumerate() {
            let nulls = nulls_of(columns.key(p));
            for (mask, &row) in masks.iter_mut().zip(heads) {
                *mask |= u32::from(nulls[row as usize] == 0) << bit;
            }
        }
        for (k, (&mask, fold)) in masks.iter().zip(folds.iter_mut()).enumerate() {
            let word = u64::from(mask);
            *fold = fold.word(word);
            fits &= fixed.put(field, word, &mut keys[k * len..][..len]);
        }
        field += 1;
        for p in parts {
            let float = schema.float_keys() >> p & 1 == 1;
            let part = Part {
                field,
                fixed,
                heads,
            };
            fits &= match (columns.key(p), float) {
                (column, false) if hashed && is_text(column) => {
                    part.put(nulls_of(column), keys, folds, |r| text_word(column, r))
                }
                (&WcolColumn::I64 { values, nulls, .. }, false) => match values {
                    IntValues::I64(v) => part.put(nulls, keys, folds, |r| v[r] as u64),
                    IntValues::I32(v) => part.put(nulls, keys, folds, |r| i64::from(v[r]) as u64),
                    IntValues::Bools(v) => part.put(nulls, keys, folds, |r| u64::from(v[r])),
                },
                (&WcolColumn::F64 { values, nulls, .. }, true) => match values {
                    FloatValues::F64(v) => {
                        part.put(nulls, keys, folds, |r| canonical(v[r]).to_bits())
                    }
                    FloatValues::F32(v) => {
                        part.put(nulls, keys, folds, |r| canonical(f64::from(v[r])).to_bits())
                    }
                },
                (
                    &WcolColumn::DictId {
                        ids,
                        nulls,
                        dictionary,
                        ..
                    },
                    float,
                ) => {
                    let entries = dictionary.as_entries();
                    match (entries.kind(), float) {
                        (EntryKind::Int, false) | (EntryKind::Float, true) => {}
                        _ => return Err(Fault::Type(p)),
                    }
                    part.put(nulls, keys, folds, |r| match entries.get(ids[r] as usize) {
                        Some(Entry::Int(v)) => v as u64,
                        Some(Entry::Float(v)) => canonical(v).to_bits(),
                        Some(Entry::Bytes(_)) => unreachable!("an entry of its dictionary's kind"),
                        None => panic!("dictionary id {} out of range", ids[r]),
                    })
                }
                _ => return Err(Fault::Type(p)),
            };
            field += 1;
        }
    }
    if !fits {
        return Err(Fault::Unproven);
    }
    for (hash, fold) in hashes.iter_mut().zip(folds.iter()) {
        *hash = fold.finish();
    }
    Ok(())
}

/// One key part's field of the new keys, and the rows they come from.
#[derive(Clone, Copy)]
struct Part<'a> {
    field: usize,
    fixed: &'a Fixed,
    heads: &'a [u32],
}

impl Part<'_> {
    /// Fold each new key's value, `word` of its row or 0 when NULL, into its hash, and put it
    /// in its field. Whether every value fits its field.
    #[inline]
    fn put(
        self,
        nulls: &[u8],
        keys: &mut [u8],
        folds: &mut [Fold],
        word: impl Fn(usize) -> u64,
    ) -> bool {
        let len = self.fixed.key_len();
        let mut fits = true;
        for (k, (&row, fold)) in self.heads.iter().zip(folds.iter_mut()).enumerate() {
            let row = row as usize;
            let w = match nulls[row] {
                0 => 0,
                _ => word(row),
            };
            *fold = fold.word(w);
            fits &= self.fixed.put(self.field, w, &mut keys[k * len..][..len]);
        }
        fits
    }
}

/// A column's presence bytes: 0 for NULL.
fn nulls_of<'c>(column: &WcolColumn<'c>) -> &'c [u8] {
    match *column {
        WcolColumn::I64 { nulls, .. }
        | WcolColumn::F64 { nulls, .. }
        | WcolColumn::DictId { nulls, .. }
        | WcolColumn::Utf8 { nulls, .. } => nulls,
    }
}

/// Whether `column` holds text: plain, or a dictionary's.
fn is_text(column: &WcolColumn<'_>) -> bool {
    match column {
        WcolColumn::Utf8 { .. } => true,
        WcolColumn::DictId { dictionary, .. } => dictionary.as_entries().kind() == EntryKind::Bytes,
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => false,
    }
}

/// The word of row `r`'s text, present: its hash.
fn text_word(column: &WcolColumn<'_>, r: usize) -> u64 {
    let text = match *column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => utf8_span(offsets, lengths, bytes, r),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => match dictionary.as_entries().get(ids[r] as usize) {
            Some(Entry::Bytes(b)) => b,
            _ => panic!("dictionary id {} out of range", ids[r]),
        },
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => unreachable!("text, checked"),
    };
    text_hash(text) as u64
}
