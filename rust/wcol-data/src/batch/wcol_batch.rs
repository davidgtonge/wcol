//! Source-agnostic WCOL batch views (Parquet decode, `.wcol` file, WCS decode).

use std::sync::Arc;

use super::values::{FloatValues, IntValues};
use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::mask::for_each_set;

/// A dictionary's entries as their Parquet page holds them, which dictionary ids index:
/// numbers little-endian at their type's width, booleans a byte each (0 or 1), and byte
/// arrays back to back after each entry's end. The scanner lends its own; [`DictEntries`]
/// owns a copy. Nothing widens or repacks them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entries<'a> {
    Bools(&'a [u8]),
    Int32(&'a [u8]),
    Int64(&'a [u8]),
    Float(&'a [u8]),
    Double(&'a [u8]),
    /// Byte arrays: each entry's end, and the entries back to back.
    Bytes(&'a [u32], &'a [u8]),
}

/// What a dictionary's entries are, whatever their width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    /// Booleans, INT32 and INT64.
    Int,
    /// FLOAT and DOUBLE.
    Float,
    Bytes,
}

/// One entry, as kernels compare, print and key it: an integer as `i64`, a float as `f64`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Entry<'a> {
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
}

impl<'a> Entries<'a> {
    pub fn len(&self) -> usize {
        match *self {
            Entries::Bools(e) => e.len(),
            Entries::Int32(e) | Entries::Float(e) => e.len() / 4,
            Entries::Int64(e) | Entries::Double(e) => e.len() / 8,
            Entries::Bytes(ends, _) => ends.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn kind(&self) -> EntryKind {
        match self {
            Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_) => EntryKind::Int,
            Entries::Float(_) | Entries::Double(_) => EntryKind::Float,
            Entries::Bytes(..) => EntryKind::Bytes,
        }
    }

    /// Entry `id`, or `None` past the last.
    #[inline]
    pub fn get(&self, id: usize) -> Option<Entry<'a>> {
        match self.kind() {
            EntryKind::Int => self.int(id).map(Entry::Int),
            EntryKind::Float => self.float(id).map(Entry::Float),
            EntryKind::Bytes => self.bytes(id).map(Entry::Bytes),
        }
    }

    /// Integer entry `id`; `None` past the last, or when the entries are not integers.
    #[inline]
    pub fn int(&self, id: usize) -> Option<i64> {
        match *self {
            Entries::Bools(e) => e.get(id).map(|&b| i64::from(b)),
            Entries::Int32(e) => le::<4>(e, id).map(|b| i64::from(i32::from_le_bytes(b))),
            Entries::Int64(e) => le::<8>(e, id).map(i64::from_le_bytes),
            _ => None,
        }
    }

    /// Float entry `id`; `None` past the last, or when the entries are not floats.
    #[inline]
    pub fn float(&self, id: usize) -> Option<f64> {
        match *self {
            Entries::Float(e) => le::<4>(e, id).map(|b| f64::from(f32::from_le_bytes(b))),
            Entries::Double(e) => le::<8>(e, id).map(f64::from_le_bytes),
            _ => None,
        }
    }

    /// Byte-array entry `id`; `None` past the last, or when the entries are numbers.
    #[inline]
    pub fn bytes(&self, id: usize) -> Option<&'a [u8]> {
        let Entries::Bytes(ends, bytes) = *self else {
            return None;
        };
        let end = *ends.get(id)? as usize;
        let start = match id {
            0 => 0,
            _ => ends[id - 1] as usize,
        };
        bytes.get(start..end)
    }

    /// Byte entry `id`, where a caller has checked there is one: its `ends` not bounding it
    /// within the bytes is a broken dictionary, not an empty text.
    pub(crate) fn held_bytes(&self, id: usize) -> WcolResult<&'a [u8]> {
        self.bytes(id)
            .ok_or_else(|| format!("dictionary entry {id} lies outside its bytes").into())
    }

    /// The entries at `ids`, in that order, as an owned copy.
    pub fn subset(&self, ids: &[u32]) -> WcolResult<DictEntries> {
        let count = self.len();
        if let Some(bad) = ids.iter().find(|id| **id as usize >= count) {
            return Err(format!("dictionary id {bad} out of range ({count} entries)").into());
        }
        let fixed = |e: &[u8], width: usize| -> Arc<Vec<u8>> {
            let mut out = Vec::with_capacity(ids.len() * width);
            for &id in ids {
                out.extend_from_slice(&e[id as usize * width..][..width]);
            }
            Arc::new(out)
        };
        Ok(match *self {
            Entries::Bools(e) => DictEntries::Bools(fixed(e, 1)),
            Entries::Int32(e) => DictEntries::Int32(fixed(e, 4)),
            Entries::Int64(e) => DictEntries::Int64(fixed(e, 8)),
            Entries::Float(e) => DictEntries::Float(fixed(e, 4)),
            Entries::Double(e) => DictEntries::Double(fixed(e, 8)),
            Entries::Bytes(..) => {
                let mut ends = Vec::with_capacity(ids.len());
                let mut bytes = Vec::new();
                for &id in ids {
                    bytes.extend_from_slice(self.held_bytes(id as usize)?);
                    ends.push(u32::try_from(bytes.len()).map_err(|_| "dictionary too large")?);
                }
                DictEntries::Bytes {
                    ends: Arc::new(ends),
                    bytes: Arc::new(bytes),
                }
            }
        })
    }
}

/// The `N` bytes of fixed-width entry `id`.
#[inline]
fn le<const N: usize>(bytes: &[u8], id: usize) -> Option<[u8; N]> {
    let at = id.checked_mul(N)?;
    bytes
        .get(at..at + N)
        .map(|b| b.try_into().expect("N bytes"))
}

/// [`Entries`] owned: a copy that outlives the scanner's step, or what a row stream installed.
/// `Arc`s, so kept rows share one copy and a stream appends chunks in place while none does.
#[derive(Clone, Debug, PartialEq)]
pub enum DictEntries {
    Bools(Arc<Vec<u8>>),
    Int32(Arc<Vec<u8>>),
    Int64(Arc<Vec<u8>>),
    Float(Arc<Vec<u8>>),
    Double(Arc<Vec<u8>>),
    Bytes {
        ends: Arc<Vec<u32>>,
        bytes: Arc<Vec<u8>>,
    },
}

impl DictEntries {
    /// A copy of `entries`, at their width.
    pub fn copy(entries: Entries<'_>) -> Self {
        let own = |e: &[u8]| Arc::new(e.to_vec());
        match entries {
            Entries::Bools(e) => Self::Bools(own(e)),
            Entries::Int32(e) => Self::Int32(own(e)),
            Entries::Int64(e) => Self::Int64(own(e)),
            Entries::Float(e) => Self::Float(own(e)),
            Entries::Double(e) => Self::Double(own(e)),
            Entries::Bytes(ends, bytes) => Self::Bytes {
                ends: Arc::new(ends.to_vec()),
                bytes: own(bytes),
            },
        }
    }

    /// INT64 entries.
    pub fn int64(values: &[i64]) -> Self {
        Self::Int64(Arc::new(
            values.iter().flat_map(|v| v.to_le_bytes()).collect(),
        ))
    }

    /// DOUBLE entries.
    pub fn double(values: &[f64]) -> Self {
        Self::Double(Arc::new(
            values.iter().flat_map(|v| v.to_le_bytes()).collect(),
        ))
    }

    /// Byte-array entries. Panics past 4 GiB of them.
    pub fn byte_arrays<T: AsRef<[u8]>>(values: &[T]) -> Self {
        let mut ends = Vec::with_capacity(values.len());
        let mut bytes = Vec::new();
        for value in values {
            bytes.extend_from_slice(value.as_ref());
            ends.push(u32::try_from(bytes.len()).expect("dictionary under 4 GiB"));
        }
        Self::Bytes {
            ends: Arc::new(ends),
            bytes: Arc::new(bytes),
        }
    }

    pub fn as_entries(&self) -> Entries<'_> {
        match self {
            Self::Bools(e) => Entries::Bools(e),
            Self::Int32(e) => Entries::Int32(e),
            Self::Int64(e) => Entries::Int64(e),
            Self::Float(e) => Entries::Float(e),
            Self::Double(e) => Entries::Double(e),
            Self::Bytes { ends, bytes } => Entries::Bytes(ends, bytes),
        }
    }

    /// Where its entries are: the same for every holder of them while one holds them, so a
    /// holder of many batches can tell a dictionary they share from another.
    pub fn place(&self) -> usize {
        match self {
            Self::Bools(e) | Self::Int32(e) | Self::Int64(e) | Self::Float(e) | Self::Double(e) => {
                Arc::as_ptr(e).addr()
            }
            Self::Bytes { ends, .. } => Arc::as_ptr(ends).addr(),
        }
    }

    /// Bytes the entries take.
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Bools(e) | Self::Int32(e) | Self::Int64(e) | Self::Float(e) | Self::Double(e) => {
                e.len()
            }
            Self::Bytes { ends, bytes } => ends.len() * size_of::<u32>() + bytes.len(),
        }
    }
}

/// Which dictionary a column's ids index ([`WcolBatch::dictionary_id`]): its batch's scope (a
/// row group), its column, and how many entries it has. A scan gives each row group's column one
/// dictionary, and a stream's dictionary only grows by appending, so the count tells a grown one
/// apart and tables built for its first entries stay right for them. The entries themselves say
/// none of this: a batch and its columns are where it is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DictionaryId {
    pub scope: u32,
    pub column: u32,
    pub entries: usize,
}

/// The dictionary a column's ids index.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum DictRef<'a> {
    /// Lent until the lender's next step, as the scanner holds it: a row kept past then copies
    /// it. The lender gives a row group's column one dictionary.
    Lent(Entries<'a>),
    /// Owned, so rows kept from it share it.
    Shared(&'a DictEntries),
}

impl<'a> DictRef<'a> {
    pub fn as_entries(self) -> Entries<'a> {
        match self {
            DictRef::Lent(entries) => entries,
            DictRef::Shared(entries) => entries.as_entries(),
        }
    }

    pub fn entry_count(self) -> usize {
        self.as_entries().len()
    }

    /// The dictionary, owned: shared when it is, copied when lent.
    pub fn keep(self) -> DictEntries {
        match self {
            DictRef::Lent(entries) => DictEntries::copy(entries),
            DictRef::Shared(entries) => entries.clone(),
        }
    }
}

/// Borrowed column in a batch. No expansion: dict ids index their dictionary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WcolColumn<'a> {
    /// Integers, at their physical width ([`IntValues`]).
    I64 {
        column: u32,
        values: IntValues<'a>,
        nulls: &'a [u8],
    },
    /// Floats, at their physical width ([`FloatValues`]).
    F64 {
        column: u32,
        values: FloatValues<'a>,
        nulls: &'a [u8],
    },
    /// Row `r`, where present, is entry `ids[r]` of `dictionary`: a present row's id is below
    /// the dictionary's length, and a NULL row's means nothing. Whoever makes one keeps that: a
    /// Parquet scan checks every id it decodes against the chunk's one dictionary, and fails
    /// with the file's error before it lends a batch; rows from another worker are checked as
    /// their frame is decoded ([`crate::RowBatchWcsIngress`]); a column derived from one has an
    /// entry for each of its input's. So a reader that finds no entry has found a bug, not bad
    /// input.
    DictId {
        column: u32,
        ids: &'a [u32],
        nulls: &'a [u8],
        dictionary: DictRef<'a>,
    },
    /// PLAIN BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY rows.
    Utf8 {
        column: u32,
        /// Packed: row `r` is `bytes[offsets[r]..offsets[r+1]]`.
        /// Lent: `offsets[r]` is the start in `bytes` and `lengths` holds the size.
        offsets: &'a [u32],
        /// `None` means packed offsets (`len == rows + 1`). `Some` means page-lent starts.
        lengths: Option<&'a [u32]>,
        bytes: &'a [u8],
        nulls: &'a [u8],
    },
}

/// Whether a presence vector, as [`WcolColumn::nulls`] gives one, marks a row NULL. Its
/// least byte, not a search for a 0: that runs a vector of rows at a time.
pub fn holds_null(nulls: &[u8]) -> bool {
    nulls.iter().fold(u8::MAX, |least, &n| least.min(n)) == 0
}

/// `len` bytes of a column's text as its last offset, its largest: if it fits, every one does.
/// Text past the 4 GiB a `u32` offset reaches is WCOL's limit on valid rows, refused as a
/// reducer refuses a value too long for it (`AggError::TooLong`): no invariant broke. A
/// length summed over rows, which may name one value many times, is summed as a `u64`: where
/// `usize` is 32 bits it would wrap before it was refused here.
#[inline]
pub fn text_end(len: impl TryInto<u32>, what: &'static str) -> WcolResult<u32> {
    (len.try_into()).map_err(|_| WcolError::new(ErrorClass::Refused, what))
}

/// Row `row`'s bytes in a [`WcolColumn::Utf8`] column.
#[inline]
pub fn utf8_span<'a>(
    offsets: &'a [u32],
    lengths: Option<&'a [u32]>,
    bytes: &'a [u8],
    row: usize,
) -> &'a [u8] {
    match lengths {
        None => &bytes[offsets[row] as usize..offsets[row + 1] as usize],
        Some(len) => {
            let start = offsets[row] as usize;
            &bytes[start..start + len[row] as usize]
        }
    }
}

/// Copy `rows` of a Utf8 column into packed offsets and bytes. Keepers retain this. Both are
/// allocated exactly, so a copy holds its strings' bytes, as its owner counts them, not a
/// doubling.
pub(crate) fn pack_utf8(
    offsets: &[u32],
    lengths: Option<&[u32]>,
    bytes: &[u8],
    rows: usize,
) -> (Vec<u32>, Vec<u8>) {
    let len = match lengths {
        None => (offsets[rows] - offsets[0]) as usize,
        Some(lengths) => lengths[..rows].iter().map(|&len| len as usize).sum(),
    };
    let mut packed_off = Vec::with_capacity(rows + 1);
    let mut packed = Vec::with_capacity(len);
    packed_off.push(0);
    for row in 0..rows {
        packed.extend_from_slice(utf8_span(offsets, lengths, bytes, row));
        packed_off.push(packed.len() as u32);
    }
    (packed_off, packed)
}

impl<'a> WcolColumn<'a> {
    /// The catalog column this is.
    pub fn column(&self) -> u32 {
        match self {
            Self::I64 { column, .. }
            | Self::F64 { column, .. }
            | Self::DictId { column, .. }
            | Self::Utf8 { column, .. } => *column,
        }
    }

    /// Whether each row is present (non-zero) or NULL (0).
    pub fn nulls(&self) -> &'a [u8] {
        match *self {
            Self::I64 { nulls, .. }
            | Self::F64 { nulls, .. }
            | Self::DictId { nulls, .. }
            | Self::Utf8 { nulls, .. } => nulls,
        }
    }

    /// Row `row`'s value, a dictionary id's being its entry; `None` when NULL. An error for an
    /// id past its dictionary's entries. Panics past the last row, as a slice index does.
    #[inline]
    pub fn entry(&self, row: usize) -> Result<Option<Entry<'a>>, &'static str> {
        if self.nulls()[row] == 0 {
            return Ok(None);
        }
        Ok(Some(match *self {
            Self::I64 { values, .. } => Entry::Int(values.get(row)),
            Self::F64 { values, .. } => Entry::Float(values.get(row)),
            Self::DictId {
                ids, dictionary, ..
            } => (dictionary.as_entries().get(ids[row] as usize))
                .ok_or("dictionary id out of range")?,
            Self::Utf8 {
                offsets,
                lengths,
                bytes,
                ..
            } => Entry::Bytes(utf8_span(offsets, lengths, bytes, row)),
        }))
    }

    /// Row `row`'s text: a string's bytes, or its byte dictionary entry's. Empty for a NULL, a
    /// number, or an id past its dictionary's entries.
    pub fn text(&self, row: usize) -> &'a [u8] {
        self.inlined_text(row)
    }

    /// [`Self::text`] in the caller's own loop, for the two that ask it of every row: a join's
    /// sizes ([`Self::text_len`]) and a top-k's ([`OwnedWcolBatch::refill_bytes`]). A call there
    /// took 0.6% and 0.5% more of a query's instructions. Not for every caller: that added 3 KB
    /// to the Node module, gzipped (2026-12-27).
    ///
    /// [`OwnedWcolBatch::refill_bytes`]: crate::OwnedWcolBatch::refill_bytes
    #[inline(always)]
    pub(crate) fn inlined_text(&self, row: usize) -> &'a [u8] {
        match *self {
            Self::Utf8 {
                offsets,
                lengths,
                bytes,
                ..
            } => utf8_span(offsets, lengths, bytes, row),
            Self::DictId {
                ids,
                nulls,
                dictionary,
                ..
            } if nulls[row] != 0 => dictionary
                .as_entries()
                .bytes(ids[row] as usize)
                .unwrap_or_default(),
            Self::DictId { .. } | Self::I64 { .. } | Self::F64 { .. } => &[],
        }
    }

    /// The bytes of `rows`' texts ([`Self::text`]) in all, a row counted each time it is there:
    /// from their lengths alone, as it runs for every batch of rows a join copies.
    pub fn text_len(&self, rows: &[usize]) -> usize {
        match *self {
            Self::Utf8 {
                offsets,
                lengths: None,
                ..
            } => (rows.iter())
                .map(|&row| (offsets[row + 1] - offsets[row]) as usize)
                .sum(),
            Self::Utf8 {
                lengths: Some(lengths),
                ..
            } => rows.iter().map(|&row| lengths[row] as usize).sum(),
            Self::DictId { dictionary, .. } => match dictionary.as_entries() {
                Entries::Bytes(..) => (rows.iter()).map(|&row| self.inlined_text(row).len()).sum(),
                _ => 0,
            },
            Self::I64 { .. } | Self::F64 { .. } => 0,
        }
    }
}

/// Row-aligned batch passed between decode, query operators, and sinks.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WcolBatch<'a> {
    pub row_count: usize,
    /// The scope of its columns' dictionaries, all of them ([`DictionaryId`]).
    pub dict_scope: u32,
    pub columns: &'a [WcolColumn<'a>],
}

impl WcolBatch<'_> {
    /// The text of its rows that `selected` selects (mask words of its rows; all without):
    /// each string column's values, and each byte dictionary column's entries. What a copy of
    /// them ([`OwnedWcolBatch::from_view`]) holds past their offsets, ids and nulls, or holds
    /// once a row stream sends their ids as plain values ([`OwnedWcolBatch::expand_dicts`]).
    /// Computed before the copy, so its room can be asked for first. Summed as a `u64`: rows
    /// may share a dictionary entry, so where `usize` is 32 bits their sum may pass it, and is
    /// then the most a `usize` holds, more than any room, not a sum that wrapped to less.
    ///
    /// [`OwnedWcolBatch::from_view`]: crate::OwnedWcolBatch::from_view
    /// [`OwnedWcolBatch::expand_dicts`]: crate::OwnedWcolBatch::expand_dicts
    pub fn text_bytes(&self, selected: Option<&[u32]>) -> usize {
        let rows = self.row_count;
        let text = |col: &WcolColumn<'_>| -> u64 {
            match selected {
                None => (0..rows).map(|row| col.text(row).len() as u64).sum(),
                Some(words) => {
                    let mut sum = 0;
                    for_each_set(words, |row| {
                        sum += if row < rows {
                            col.text(row).len() as u64
                        } else {
                            0
                        }
                    });
                    sum
                }
            }
        };
        let text: u64 = self
            .columns
            .iter()
            .filter(|col| match col {
                WcolColumn::Utf8 { .. } => true,
                WcolColumn::DictId { dictionary, .. } => {
                    matches!(dictionary.as_entries(), Entries::Bytes(..))
                }
                WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => false,
            })
            .map(text)
            .sum();
        usize::try_from(text).unwrap_or(usize::MAX)
    }

    /// Which dictionary `dictionary` is, that of its column `column`.
    pub fn dictionary_id(&self, column: u32, dictionary: DictRef<'_>) -> DictionaryId {
        DictionaryId {
            scope: self.dict_scope,
            column,
            entries: dictionary.entry_count(),
        }
    }
}

/// `views` emptied, for views of another lifetime: its room, not its contents, outlives them.
/// Whoever builds a batch's column views again and again keeps one room for them this way.
pub fn emptied_views<'b>(mut views: Vec<WcolColumn<'_>>) -> Vec<WcolColumn<'b>> {
    views.clear();
    // std collects a vector into one of the same layout in place, keeping its allocation
    // (`frames_build_their_column_views_in_one_room` checks it).
    views.into_iter().map(|_| unreachable!()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_is_the_rows_value_whatever_holds_it() {
        let nulls = &[1, 0][..];
        let ints = WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[-7, 9]),
            nulls,
        };
        let floats = WcolColumn::F64 {
            column: 0,
            values: FloatValues::F32(&[1.5, 9.0]),
            nulls,
        };
        let text = WcolColumn::Utf8 {
            column: 0,
            offsets: &[0, 2, 3],
            lengths: None,
            bytes: b"abc",
            nulls,
        };
        for (column, value) in [
            (ints, Entry::Int(-7)),
            (floats, Entry::Float(1.5)),
            (text, Entry::Bytes(b"ab")),
        ] {
            assert_eq!(column.entry(0), Ok(Some(value)));
            assert_eq!(column.entry(1), Ok(None));
        }
    }

    #[test]
    fn a_dictionary_ids_entry_is_checked_unless_its_row_is_null() {
        let dictionary = DictEntries::byte_arrays(&["a", "bc"]);
        let column = WcolColumn::DictId {
            column: 0,
            ids: &[1, 2, 2],
            nulls: &[1, 1, 0],
            dictionary: DictRef::Shared(&dictionary),
        };
        assert_eq!(column.entry(0), Ok(Some(Entry::Bytes(b"bc"))));
        assert_eq!(column.entry(1), Err("dictionary id out of range"));
        // A NULL row's id may be any the scanner left.
        assert_eq!(column.entry(2), Ok(None));
    }

    #[test]
    fn entries_whose_ends_pass_their_bytes_are_an_error_not_empty_text() {
        let broken = DictEntries::Bytes {
            ends: Arc::new(vec![1, 9]),
            bytes: Arc::new(b"abc".to_vec()),
        };
        let error = broken.as_entries().subset(&[0, 1]).unwrap_err();
        assert_eq!(error.class(), crate::error::ErrorClass::Bug);
        assert_eq!(error.as_str(), "dictionary entry 1 lies outside its bytes");
    }
}
