//! Source-agnostic WCOL batch views (Parquet decode, `.wcol` file, WCS decode).

use super::dictionary::{DictRef, DictionaryId, Entries, Entry, EntryKind};
use super::values::{FloatValues, IntValues};
use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::mask::{each_row, for_each_set};

/// Borrowed column in a batch. No expansion: dict ids index their dictionary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WcolColumn<'a> {
    /// Integers, at their physical width ([`IntValues`]).
    I64 {
        column: u32,
        values: IntValues<'a>,
        present: &'a [u8],
    },
    /// Floats, at their physical width ([`FloatValues`]).
    F64 {
        column: u32,
        values: FloatValues<'a>,
        present: &'a [u8],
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
        present: &'a [u8],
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
        present: &'a [u8],
    },
}

/// Whether a presence vector, as [`WcolColumn::present`] gives one, marks a row NULL. Its
/// least byte, not a search for a 0: that runs a vector of rows at a time.
pub fn holds_null(present: &[u8]) -> bool {
    present.iter().fold(u8::MAX, |least, &n| least.min(n)) == 0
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

/// Why [`WcolColumn::each_int`] has nothing of column `column`: a bug of what asks.
fn no_integers(column: u32) -> WcolError {
    format!("column {column} is read as integers, and holds none").into()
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
) -> WcolResult<(Vec<u32>, Vec<u8>)> {
    let len = match lengths {
        None => u64::from(offsets[rows] - offsets[0]),
        Some(lengths) => lengths[..rows].iter().map(|&len| u64::from(len)).sum(),
    };
    let len = text_end(len, "a batch of text past 4 GiB")? as usize;
    let mut packed_off = Vec::with_capacity(rows + 1);
    let mut packed = Vec::with_capacity(len);
    packed_off.push(0);
    for row in 0..rows {
        packed.extend_from_slice(utf8_span(offsets, lengths, bytes, row));
        packed_off.push(packed.len() as u32);
    }
    Ok((packed_off, packed))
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
    pub fn present(&self) -> &'a [u8] {
        match *self {
            Self::I64 { present, .. }
            | Self::F64 { present, .. }
            | Self::DictId { present, .. }
            | Self::Utf8 { present, .. } => present,
        }
    }

    /// Its rows, if it has a value and a presence for each.
    pub(super) fn rows(&self) -> Option<usize> {
        let rows = match *self {
            Self::I64 { values, .. } => values.len(),
            Self::F64 { values, .. } => values.len(),
            Self::DictId { ids, .. } => ids.len(),
            // A leading 0, then each row's end.
            Self::Utf8 {
                offsets,
                lengths: None,
                ..
            } => offsets.len().checked_sub(1)?,
            Self::Utf8 {
                offsets,
                lengths: Some(lengths),
                ..
            } => (offsets.len() == lengths.len()).then_some(offsets.len())?,
        };
        (self.present().len() == rows).then_some(rows)
    }

    /// Row `row`'s value, a dictionary id's being its entry; `None` when NULL. An error for an
    /// id past its dictionary's entries. Panics past the last row, as a slice index does.
    #[inline]
    pub fn entry(&self, row: usize) -> Result<Option<Entry<'a>>, &'static str> {
        if self.present()[row] == 0 {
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

    /// `f` of each of its first `rows` rows that `selected` keeps (mask words; all without), and its
    /// integer, `None` of a NULL: how the column holds them is asked once, not once a row.
    #[inline]
    pub fn each_int(
        self,
        rows: usize,
        selected: Option<&[u32]>,
        mut f: impl FnMut(usize, Option<i64>),
    ) -> WcolResult<()> {
        let present = self.present();
        let mut give = |row: usize, value: i64| f(row, (present[row] != 0).then_some(value));
        match self {
            Self::I64 { values, .. } => match values {
                IntValues::I64(v) => each_row(rows, selected, |row| give(row, v[row])),
                IntValues::I32(v) => each_row(rows, selected, |row| give(row, v[row].into())),
                IntValues::Bools(v) => each_row(rows, selected, |row| give(row, v[row].into())),
            },
            Self::DictId {
                column,
                ids,
                dictionary,
                ..
            } => {
                let entries = dictionary.as_entries();
                if entries.kind() != EntryKind::Int {
                    return Err(no_integers(column));
                }
                // A NULL row's id may be any.
                each_row(rows, selected, |row| {
                    let value = (present[row] != 0).then(|| entries.int(ids[row] as usize));
                    f(row, value.flatten())
                })
            }
            Self::F64 { column, .. } | Self::Utf8 { column, .. } => {
                return Err(no_integers(column))
            }
        }
        Ok(())
    }

    /// Row `row`'s text: a string's bytes, or its byte dictionary entry's. Empty for a number, a
    /// NULL's id, or an id past its dictionary's entries. A NULL string's is whatever bytes the
    /// column holds for it: whoever must tell it from a text reads [`Self::present`].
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
                present,
                dictionary,
                ..
            } if present[row] != 0 => dictionary
                .as_entries()
                .bytes(ids[row] as usize)
                .unwrap_or_default(),
            Self::DictId { .. } | Self::I64 { .. } | Self::F64 { .. } => &[],
        }
    }

    /// The bytes of `rows`' texts ([`Self::text`]) in all, a row counted each time it is there:
    /// from their lengths alone, as it runs for every batch of rows a join copies. A `u64`, as
    /// [`text_end`] says.
    pub fn text_len(&self, rows: &[usize]) -> u64 {
        match *self {
            Self::Utf8 {
                offsets,
                lengths: None,
                ..
            } => (rows.iter())
                .map(|&row| u64::from(offsets[row + 1] - offsets[row]))
                .sum(),
            Self::Utf8 {
                lengths: Some(lengths),
                ..
            } => rows.iter().map(|&row| u64::from(lengths[row])).sum(),
            Self::DictId { dictionary, .. } => match dictionary.as_entries() {
                Entries::Bytes(..) => (rows.iter())
                    .map(|&row| self.inlined_text(row).len() as u64)
                    .sum(),
                _ => 0,
            },
            Self::I64 { .. } | Self::F64 { .. } => 0,
        }
    }
}

/// Row-aligned batch passed between decode, query operators, and sinks.
///
/// Each of its columns has a value and a presence for every row: [`Self::new`] checks it, and is
/// how other crates make one.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct WcolBatch<'a> {
    pub row_count: usize,
    /// The scope of its columns' dictionaries, all of them ([`DictionaryId`]).
    pub dict_scope: u32,
    pub columns: &'a [WcolColumn<'a>],
}

/// A batch's columns are not all of its rows: whoever built it is wrong, not its input.
pub(super) const MISALIGNED: &str = "misaligned batch columns";

impl<'a> WcolBatch<'a> {
    /// `row_count` rows of `columns`, whose dictionaries are of `dict_scope`: an error unless
    /// each column has a value and a presence for every row, and no more.
    pub fn new(
        row_count: usize,
        dict_scope: u32,
        columns: &'a [WcolColumn<'a>],
    ) -> WcolResult<Self> {
        if !columns
            .iter()
            .all(|column| column.rows() == Some(row_count))
        {
            return Err(MISALIGNED.into());
        }
        Ok(Self {
            row_count,
            dict_scope,
            columns,
        })
    }

    /// The text of its rows that `selected` selects (mask words of its rows; all without):
    /// each string column's values, and each byte dictionary column's entries. What a copy of
    /// them ([`OwnedWcolBatch::from_view`]) holds past their offsets, ids and presence, or holds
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
    use crate::DictEntries;

    #[test]
    fn an_entry_is_the_rows_value_whatever_holds_it() {
        let present = &[1, 0][..];
        let ints = WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[-7, 9]),
            present,
        };
        let floats = WcolColumn::F64 {
            column: 0,
            values: FloatValues::F32(&[1.5, 9.0]),
            present,
        };
        let text = WcolColumn::Utf8 {
            column: 0,
            offsets: &[0, 2, 3],
            lengths: None,
            bytes: b"abc",
            present,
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
            present: &[1, 1, 0],
            dictionary: DictRef::Shared(&dictionary),
        };
        assert_eq!(column.entry(0), Ok(Some(Entry::Bytes(b"bc"))));
        assert_eq!(column.entry(1), Err("dictionary id out of range"));
        // A NULL row's id may be any the scanner left.
        assert_eq!(column.entry(2), Ok(None));
    }
}
