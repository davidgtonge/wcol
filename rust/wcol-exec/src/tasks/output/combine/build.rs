//! A segment's keys, a key part at a time: which kept rows start a run of one key
//! ([`mark_runs`]), then each new key's bytes, as the schema's tables store them, and its hash,
//! folded value by value as every other form of the key is ([`write_keys`]). Each part is
//! written a column at a time: every new key's word gathered, folded into its hash, then stored
//! packed at its field's width ([`Fixed::put_column`]) or in the canonical key; a text part's
//! values are hashed and copied into their canonical keys the same way.
//!
//! A value's word is the canonical key's: an integer, a float's canonical bits, a text value's
//! hash where the plan keys text by it, or 0 for NULL.

use core::ops::Range;

use wcol_aggregate::agg::{canonical, KeptRows};
use wcol_aggregate::pack::{Fixed, Packing};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::Fold;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_data::{utf8_span, Entry, EntryKind, FloatValues, IntValues, WcolColumn};

use super::{words, Columns};
use crate::program::aggregates::text_hash;

/// Why a segment's new keys were not written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    /// A NULL in a part whose column the plan took to have none.
    Null,
    /// A value past its part's proven width, its column's type's.
    Wide,
    /// Key part `p`'s column holds values of another type than the part.
    Type(usize),
}

/// The plan takes a column to have no NULL from its file's statistics, so one is the file's fault
/// unless the plan is wrong of a column it made, which looks the same from here: the text says
/// both. No file's value is wider than its type, as it is read.
impl From<Fault> for WcolError {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::Null => WcolError::new(
                ErrorClass::BadInput,
                "a column it groups by holds a NULL, and its file's statistics count none: they \
                 are wrong, or WCOL's plan is",
            ),
            Fault::Wide => "a value in a key is wider than its column's type".into(),
            Fault::Type(p) => {
                format!("key part {p}'s column holds values of another type than the plan's").into()
            }
        }
    }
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
        let (rows, holds_null) = (rows.clone(), columns.key_holds_null(k));
        match *columns.key(k) {
            WcolColumn::I64 {
                values, present: n, ..
            } => match values {
                IntValues::I64(v) => slice_changes(starts, kept, rows, holds_null.then_some(n), v),
                IntValues::I32(v) => slice_changes(starts, kept, rows, holds_null.then_some(n), v),
                IntValues::Bools(v) => {
                    slice_changes(starts, kept, rows, holds_null.then_some(n), v)
                }
            },
            WcolColumn::F64 {
                values, present: n, ..
            } => match values {
                FloatValues::F64(v) => changes(starts, kept, rows, holds_null.then_some(n), |r| {
                    canonical(v[r]).to_bits()
                }),
                FloatValues::F32(v) => changes(starts, kept, rows, holds_null.then_some(n), |r| {
                    canonical(f64::from(v[r])).to_bits()
                }),
            },
            WcolColumn::DictId {
                ids, present: n, ..
            } => slice_changes(starts, kept, rows, holds_null.then_some(n), ids),
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                present: n,
                ..
            } => changes(starts, kept, rows, holds_null.then_some(n), |r| {
                utf8_span(offsets, lengths, bytes, r)
            }),
        }
    }
}

/// Set the bit of each kept row of `rows` past the first whose value differs from the kept
/// row's before it: `value` of the row, or NULL where `present`, when the batch holds one, says
/// so.
fn changes<T: PartialEq>(
    starts: &mut [u32],
    kept: &[u32],
    rows: Range<usize>,
    present: Option<&[u8]>,
    value: impl Fn(usize) -> T,
) {
    match present {
        Some(present) => {
            let value = |r| (present[r] != 0).then(|| value(r));
            compare(starts, kept, rows, value, None)
        }
        None => compare(starts, kept, rows, value, None),
    }
}

/// [`changes`] of the values `values` holds, which a whole word with no NULL compares as one
/// array ([`word_changes`]).
fn slice_changes<T: PartialEq + Copy>(
    starts: &mut [u32],
    kept: &[u32],
    rows: Range<usize>,
    present: Option<&[u8]>,
    values: &[T],
) {
    match present {
        Some(_) => changes(starts, kept, rows, present, |r| values[r]),
        None => compare(starts, kept, rows, |r| values[r], Some(values)),
    }
}

/// [`changes`] by `value`, of the values `slice` holds when given. Where most of the
/// selection's words keep all their rows, such a word, the row before it kept, compares each
/// row with the one before it at once; any other word, and every word of a sparser selection,
/// each kept row with the kept row before it.
fn compare<T: PartialEq>(
    starts: &mut [u32],
    kept: &[u32],
    rows: Range<usize>,
    value: impl Fn(usize) -> T,
    slice: Option<&[T]>,
) {
    if !mostly_whole(&kept[rows.start >> 5..rows.end.div_ceil(32)]) {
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
        return;
    }
    let mut last: Option<usize> = None;
    for (w, bits) in words(rows) {
        let (rest, base) = (kept[w] & bits, w << 5);
        if rest == u32::MAX && last.is_some_and(|row| row + 1 == base) {
            starts[w] |= match slice {
                Some(values) => word_changes(values, base),
                None => (0..32).fold(0, |changed, i| {
                    changed | u32::from(value(base + i) != value(base + i - 1)) << i
                }),
            };
            last = Some(base + 31);
        } else {
            starts[w] |= changed_rows(base, rest, &mut last, &value);
        }
    }
}

/// The rows of the word at `base` whose value in `values` differs from the row's before it: the
/// word and the row before it as one array, so the comparisons check no bounds and run in vector
/// lanes.
#[inline(always)]
fn word_changes<T: PartialEq>(values: &[T], base: usize) -> u32 {
    let window: &[T; 33] = values[base - 1..base + 32]
        .try_into()
        .expect("a word of rows and the row before it");
    (0..32).fold(0, |changed, i| {
        changed | u32::from(window[i + 1] != window[i]) << i
    })
}

/// Whether most of `kept`'s words keep all 32 rows. Testing a word for it pays only then: the
/// whole-word pass sets up its bounds checks for each word it meets.
fn mostly_whole(kept: &[u32]) -> bool {
    kept.iter().filter(|&&word| word == u32::MAX).count() * 2 >= kept.len()
}

/// The bits of the rows of word `base` in `rest` whose value differs from the kept row's
/// before it, `last`, which each becomes.
#[inline(always)]
fn changed_rows<T: PartialEq>(
    base: usize,
    mut rest: u32,
    last: &mut Option<usize>,
    value: &impl Fn(usize) -> T,
) -> u32 {
    let mut changed = 0;
    while rest != 0 {
        let bit = rest.trailing_zeros();
        rest &= rest - 1;
        let row = base + bit as usize;
        if let Some(before) = *last {
            changed |= u32::from(value(row) != value(before)) << bit;
        }
        *last = Some(row);
    }
    changed
}

/// The bytes row `r`'s value of a text part, held by `column`, adds to its canonical key: none
/// for NULL. A column of another type adds none, and [`write_keys`] refuses it.
// Always inlined: a call for each run took 1% more instructions of a GROUP BY of a long text.
#[inline(always)]
pub(super) fn text_len(column: &WcolColumn<'_>, r: usize) -> usize {
    match *column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            present,
            ..
        } if present[r] != 0 => match lengths {
            None => (offsets[r + 1] - offsets[r]) as usize,
            Some(lengths) => lengths[r] as usize,
        },
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } if present[r] != 0 => dictionary
            .as_entries()
            .bytes(ids[r] as usize)
            .map_or(0, <[u8]>::len),
        _ => 0,
    }
}

/// The new keys' scratch: each one's row, its word of the part being written and its hash's
/// fold so far.
pub(super) struct Scratch<'a> {
    pub heads: &'a [u32],
    pub words: &'a mut [u64],
    pub folds: &'a mut [Fold],
}

/// Where the new keys go: key `k` at `offsets[k]..offsets[k + 1]` of `keys`, its hash at
/// `hashes[k]`.
pub(super) struct Written<'a> {
    pub offsets: &'a mut [u32],
    pub keys: &'a mut [u8],
    pub hashes: &'a mut [u64],
}

/// How a key holds a text part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TextKeys {
    /// Its bytes.
    Stored,
    /// Its hash, a numeric part (`hashes_text_distinct`).
    Hashed,
}

/// Write the keys of the rows `scratch.heads`, one key each, as `schema`'s tables store them,
/// key `k` at `offsets[k]..offsets[k + 1]` of `keys`, and each one's hash into `hashes`: segment
/// by segment, its mask, its numeric parts', then its text parts' values, each folded into the
/// keys' hashes as it is stored.
pub(super) fn write_keys(
    schema: &Schema,
    columns: Columns<'_, '_>,
    text: TextKeys,
    mut scratch: Scratch<'_>,
    Written {
        offsets,
        keys,
        hashes,
    }: Written<'_>,
) -> Result<(), Fault> {
    scratch.folds.fill(Fold::START);
    match schema.packing() {
        Packing::Fixed(fixed) => write_packed(schema, fixed, columns, text, &mut scratch, keys)?,
        Packing::Canonical => write_canonical(schema, columns, &mut scratch, offsets, keys)?,
    }
    for (hash, fold) in hashes.iter_mut().zip(scratch.folds.iter()) {
        *hash = fold.finish();
    }
    Ok(())
}

/// The keys packed, one after another: a field a column at a time, the segment's mask, then
/// each part's.
fn write_packed(
    schema: &Schema,
    fixed: &Fixed,
    columns: Columns<'_, '_>,
    text: TextKeys,
    s: &mut Scratch<'_>,
    keys: &mut [u8],
) -> Result<(), Fault> {
    let keys = &mut keys[..s.heads.len() * fixed.key_len()];
    let (mut nulls_fit, mut fits) = (true, true);
    for (segment, (_, parts)) in schema.segments().into_iter().enumerate() {
        if parts.is_empty() {
            continue;
        }
        mask_words(columns, parts.clone(), s.heads, s.words);
        fold_words(s.folds, s.words);
        nulls_fit &= fixed.put_column(fixed.mask_field(segment), s.words, keys);
        for (i, p) in parts.enumerate() {
            let float = schema.float_keys() >> p & 1 == 1;
            gather(columns.key(p), p, float, text, s.heads, s.words)?;
            fold_words(s.folds, s.words);
            fits &= fixed.put_column(fixed.part_field(segment, i), s.words, keys);
        }
    }
    match (nulls_fit, fits) {
        (true, true) => Ok(()),
        (false, _) => Err(Fault::Null),
        (true, false) => Err(Fault::Wide),
    }
}

/// The keys canonical, each at its offsets: a segment's mask and numeric parts a column at a
/// time at their fixed places, then its text parts', each value after the last.
fn write_canonical(
    schema: &Schema,
    columns: Columns<'_, '_>,
    s: &mut Scratch<'_>,
    offsets: &mut [u32],
    keys: &mut [u8],
) -> Result<(), Fault> {
    // Key `k`'s end, `offsets[k + 1]`, is where it is written to: moved back to the key's
    // start, it comes back to its end as the key's bytes go in, in order.
    offsets.copy_within(..s.heads.len(), 1);
    let at = &mut offsets[1..];
    let (strings, floats) = (schema.string_keys(), schema.float_keys());
    for (layout, parts) in schema.segments() {
        if parts.is_empty() {
            continue;
        }
        mask_words(columns, parts.clone(), s.heads, s.words);
        fold_words(s.folds, s.words);
        // A canonical key's mask is its first four bytes, big-endian, as is its texts' lengths.
        for (&at, &mask) in at.iter().zip(s.words.iter()) {
            keys[at as usize..][..4].copy_from_slice(&(mask as u32).to_be_bytes());
        }
        for (q, p) in parts.clone().filter(|&p| strings >> p & 1 == 0).enumerate() {
            gather(
                columns.key(p),
                p,
                floats >> p & 1 == 1,
                TextKeys::Stored,
                s.heads,
                s.words,
            )?;
            fold_words(s.folds, s.words);
            for (&at, &word) in at.iter().zip(s.words.iter()) {
                layout.put_numeric(&mut keys[at as usize..], q, word);
            }
        }
        let texts_at = layout.strings_at() as u32;
        at.iter_mut().for_each(|at| *at += texts_at);
        for p in parts.filter(|&p| strings >> p & 1 == 1) {
            put_texts(columns.key(p), p, s.heads, s.folds, at, keys)?;
        }
    }
    Ok(())
}

/// Write into `words` each new key's NULL mask of the segment of `parts`: bit `i` set when its
/// `i`th part is NULL.
fn mask_words(columns: Columns<'_, '_>, parts: Range<usize>, heads: &[u32], words: &mut [u64]) {
    words.fill(0);
    for (bit, p) in parts.enumerate() {
        // With no NULL in the batch, the part's bit is 0 in every key.
        if !columns.key_holds_null(p) {
            continue;
        }
        let present = columns.key(p).present();
        for (mask, &row) in words.iter_mut().zip(heads) {
            *mask |= u64::from(present[row as usize] == 0) << bit;
        }
    }
}

fn fold_words(folds: &mut [Fold], words: &[u64]) {
    for (fold, &word) in folds.iter_mut().zip(words) {
        *fold = fold.word(word);
    }
}

/// Fold the keys of the rows `s.heads` as [`write_keys`] does, writing none of them.
pub(super) fn fold_keys(
    schema: &Schema,
    columns: Columns<'_, '_>,
    s: Scratch<'_>,
) -> Result<(), Fault> {
    s.folds.fill(Fold::START);
    let (strings, floats) = (schema.string_keys(), schema.float_keys());
    for (_, parts) in schema.segments() {
        if parts.is_empty() {
            continue;
        }
        mask_words(columns, parts.clone(), s.heads, s.words);
        fold_words(s.folds, s.words);
        for p in parts.clone().filter(|&p| strings >> p & 1 == 0) {
            let float = floats >> p & 1 == 1;
            gather(columns.key(p), p, float, TextKeys::Stored, s.heads, s.words)?;
            fold_words(s.folds, s.words);
        }
        for p in parts.filter(|&p| strings >> p & 1 == 1) {
            for_each_text(columns.key(p), p, s.heads, |k, text| {
                s.folds[k] = s.folds[k].string(text);
            })?;
        }
    }
    Ok(())
}

/// Write each new key's value of text part `p`, held by `column`, where `at` points in its key:
/// its length, then its bytes, a NULL's none. Each value is folded into its key's hash, and
/// `at` moved past it.
fn put_texts(
    column: &WcolColumn<'_>,
    p: usize,
    heads: &[u32],
    folds: &mut [Fold],
    at: &mut [u32],
    keys: &mut [u8],
) -> Result<(), Fault> {
    for_each_text(column, p, heads, |k, text| {
        let start = at[k] as usize;
        // A value is within a frame payload, so its length fits a `u32`.
        let len = text.len() as u32;
        keys[start..start + 4].copy_from_slice(&len.to_be_bytes());
        keys[start + 4..][..text.len()].copy_from_slice(text);
        folds[k] = folds[k].string(text);
        at[k] += 4 + len;
    })
}

/// Give `each` the value of text part `p`, held by `column`, of each of `heads`' rows, and its
/// place among them: a NULL's is empty.
#[inline]
fn for_each_text(
    column: &WcolColumn<'_>,
    p: usize,
    heads: &[u32],
    mut each: impl FnMut(usize, &[u8]),
) -> Result<(), Fault> {
    let rows = heads.iter().map(|&row| row as usize).enumerate();
    match *column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            present,
            ..
        } => rows.for_each(|(k, r)| match present[r] {
            0 => each(k, &[]),
            _ => each(k, utf8_span(offsets, lengths, bytes, r)),
        }),
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } if dictionary.as_entries().kind() == EntryKind::Bytes => {
            let entries = dictionary.as_entries();
            rows.for_each(|(k, r)| match present[r] {
                0 => each(k, &[]),
                _ => each(
                    k,
                    (entries.bytes(ids[r] as usize)).unwrap_or_else(|| no_entry(ids[r])),
                ),
            })
        }
        _ => return Err(Fault::Type(p)),
    }
    Ok(())
}

/// Write into `words` the word of key part `p`, held by `column`, of each of `heads`' rows.
fn gather(
    column: &WcolColumn<'_>,
    p: usize,
    float: bool,
    text: TextKeys,
    heads: &[u32],
    words: &mut [u64],
) -> Result<(), Fault> {
    match (column, float) {
        (column, false) if text == TextKeys::Hashed && is_text(column) => {
            fill(words, heads, column.present(), |r| text_word(column, r))
        }
        (
            &WcolColumn::I64 {
                values, present, ..
            },
            false,
        ) => match values {
            IntValues::I64(v) => fill(words, heads, present, |r| v[r] as u64),
            IntValues::I32(v) => fill(words, heads, present, |r| i64::from(v[r]) as u64),
            IntValues::Bools(v) => fill(words, heads, present, |r| u64::from(v[r])),
        },
        (
            &WcolColumn::F64 {
                values, present, ..
            },
            true,
        ) => match values {
            FloatValues::F64(v) => fill(words, heads, present, |r| canonical(v[r]).to_bits()),
            FloatValues::F32(v) => fill(words, heads, present, |r| {
                canonical(f64::from(v[r])).to_bits()
            }),
        },
        (
            &WcolColumn::DictId {
                ids,
                present,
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
            fill(words, heads, present, |r| {
                match entries.get(ids[r] as usize) {
                    Some(Entry::Int(v)) => v as u64,
                    Some(Entry::Float(v)) => canonical(v).to_bits(),
                    Some(Entry::Bytes(_)) => unreachable!("an entry of its dictionary's kind"),
                    None => no_entry(ids[r]),
                }
            })
        }
        _ => return Err(Fault::Type(p)),
    }
    Ok(())
}

/// Write into `words` the `word` of each of `heads`' rows, or 0 where `present` says NULL.
#[inline]
fn fill(words: &mut [u64], heads: &[u32], present: &[u8], word: impl Fn(usize) -> u64) {
    for (w, &row) in words.iter_mut().zip(heads) {
        let row = row as usize;
        *w = match present[row] {
            0 => 0,
            _ => word(row),
        };
    }
}

/// A present row's dictionary id with no entry, which no batch holds
/// ([`WcolColumn::DictId`]): a scan ends with the file's own error before it lends a batch of a
/// page with such an id, so this is a broken engine and never a damaged file.
#[cold]
#[inline(never)]
fn no_entry(id: u32) -> ! {
    panic!("dictionary id {id} out of range")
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
            _ => no_entry(ids[r]),
        },
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => unreachable!("text, checked"),
    };
    text_hash(text) as u64
}
