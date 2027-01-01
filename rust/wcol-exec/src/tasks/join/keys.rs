//! The keys of a join side's rows, compared by a word each and, where a word does not tell them
//! apart, whole.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::WcolResult;
use wcol_data::{IntValues, WcolBatch, WcolColumn};

use super::program::KeyPair;
use crate::tasks::output::combine::{RowHashes, ROW_HASH_BYTES};

/// Rows hashed at once.
const HASH_ROWS: usize = 4096;

/// What a row's key takes of a [`Keys`] whose words tell its keys apart: its word, and whether it
/// may match.
const WORD_BYTES: usize = size_of::<u64>() + size_of::<bool>();

/// What a whole key holds of each part besides a text's bytes: its NULL flag, and an integer or a
/// text's length.
const PART_BYTES: usize = 1 + size_of::<i64>();

/// What a row's key of `parts` parts takes besides its texts, where it is hashed and held whole.
const fn hashed_bytes(parts: usize) -> usize {
    WORD_BYTES + size_of::<usize>() + parts * PART_BYTES
}

/// What [`Keys`] of `key`'s build or probe side hold for each row at most, besides its texts, and
/// what hashing a batch's keys of both sides does.
pub(super) fn floor_bytes(key: &[KeyPair], catalog: &[CatalogColumn]) -> usize {
    let is_integer = |id: u32| {
        let column = catalog.get(id as usize);
        column.is_some_and(|column| column.kind() == ColumnKind::Number)
    };
    match key {
        [pair] if !pair.null_safe && is_integer(pair.probe) => WORD_BYTES,
        _ => hashed_bytes(key.len()) + 2 * ROW_HASH_BYTES,
    }
}

/// Each row's key of some columns.
pub(crate) struct Keys {
    /// What rows are looked up by: the integer of a key of one, else the key's hash, the
    /// exchange's.
    pub(super) words: Vec<u64>,
    /// Whether each row may match: NULL in no part compared by `=`.
    pub(super) present: Vec<bool>,
    /// The keys whole, unless each is its word.
    whole: Option<WholeKeys>,
}

/// Each row's key, written so that two rows' keys are equal exactly when their bytes are: for each
/// part, whether it is NULL, then an integer's 8 bytes, or a text's length and bytes.
struct WholeKeys {
    bytes: Vec<u8>,
    /// Each row's key's end in `bytes`.
    ends: Vec<usize>,
}

/// A key's column, and whether it is compared NULL-safe.
type Part<'a> = (&'a WcolColumn<'a>, bool);

impl Keys {
    /// The keys of `view`'s rows by `parts`, each a column and whether it is compared
    /// NULL-safe; each a plain integer or text column. `hashes` hashes those columns.
    pub(crate) fn new(
        view: &WcolBatch<'_>,
        parts: impl Iterator<Item = (u32, bool)>,
        hashes: &mut RowHashes,
    ) -> WcolResult<Self> {
        let parts = columns(view, parts)?;
        let mut present = vec![true; view.row_count];
        for (column, _) in parts.iter().filter(|(_, null_safe)| !null_safe) {
            for (row, present) in present.iter_mut().enumerate() {
                *present &= !is_null(column, row);
            }
        }
        let (words, whole) = match integer(&parts) {
            Some(values) => {
                let words = (0..view.row_count).map(|row| values.get(row) as u64);
                (words.collect(), None)
            }
            None => {
                let words = hashed(view, &present, hashes)?;
                (words, Some(WholeKeys::new(view.row_count, &parts)))
            }
        };
        Ok(Self {
            words,
            present,
            whole,
        })
    }

    /// What the keys of `view`'s rows take.
    pub(super) fn bytes_for(
        view: &WcolBatch<'_>,
        parts: impl Iterator<Item = (u32, bool)>,
    ) -> WcolResult<usize> {
        let parts = columns(view, parts)?;
        let rows = view.row_count;
        Ok(match integer(&parts) {
            Some(_) => rows * WORD_BYTES,
            None => rows * hashed_bytes(parts.len()) + text_bytes(rows, &parts),
        })
    }

    /// Whether row `row`'s key is `other`'s of `other_row`.
    #[inline]
    pub(super) fn same(&self, row: usize, other: &Self, other_row: usize) -> bool {
        self.words[row] == other.words[other_row]
            && match (&self.whole, &other.whole) {
                (None, None) => true,
                (Some(own), Some(other)) => own.get(row) == other.get(other_row),
                _ => false,
            }
    }
}

/// The columns of `parts` in `view`.
fn columns<'a>(
    view: &'a WcolBatch<'a>,
    parts: impl Iterator<Item = (u32, bool)>,
) -> WcolResult<Vec<Part<'a>>> {
    let column = |(id, null_safe)| match view.columns.iter().find(|c| c.column() == id) {
        Some(column @ (WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. })) => {
            Ok((column, null_safe))
        }
        _ => Err(format!("a join key, column {id}, of neither integers nor text").into()),
    };
    parts.map(column).collect()
}

/// The values of a key that is one integer, where NULL matches nothing: each is its row's word.
fn integer<'a>(parts: &[Part<'a>]) -> Option<&'a IntValues<'a>> {
    match parts {
        [(WcolColumn::I64 { values, .. }, false)] => Some(values),
        _ => None,
    }
}

/// The hash of each of `view`'s rows that is `present`.
fn hashed(view: &WcolBatch<'_>, present: &[bool], hashes: &mut RowHashes) -> WcolResult<Vec<u64>> {
    let n = view.row_count;
    let mut words = vec![0; n];
    // A part of the rows at a time, so that the hasher's buffer stays small.
    let mut kept = Vec::with_capacity(HASH_ROWS.min(n));
    for start in (0..n).step_by(HASH_ROWS) {
        kept.clear();
        let part = (start..n.min(start + HASH_ROWS)).filter(|&row| present[row]);
        kept.extend(part.map(|row| row as u32));
        for (&row, &hash) in kept.iter().zip(hashes.hash(view, &kept)?) {
            words[row as usize] = hash;
        }
    }
    Ok(words)
}

impl WholeKeys {
    fn new(rows: usize, parts: &[Part<'_>]) -> Self {
        // Room for all of them at once, as the task's room counts them ([`Keys::bytes_for`]).
        let bytes = rows * parts.len() * PART_BYTES + text_bytes(rows, parts);
        let mut keys = Self {
            bytes: Vec::with_capacity(bytes),
            ends: Vec::with_capacity(rows),
        };
        for row in 0..rows {
            for (column, _) in parts {
                let null = is_null(column, row);
                keys.bytes.push(u8::from(null));
                match column {
                    WcolColumn::I64 { values, .. } => {
                        let value = if null { 0 } else { values.get(row) };
                        keys.bytes.extend_from_slice(&value.to_le_bytes());
                    }
                    _ => {
                        let text = if null { &[] } else { column.text(row) };
                        keys.bytes
                            .extend_from_slice(&(text.len() as u64).to_le_bytes());
                        keys.bytes.extend_from_slice(text);
                    }
                }
            }
            keys.ends.push(keys.bytes.len());
        }
        keys
    }

    fn get(&self, row: usize) -> &[u8] {
        let start = row.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start..self.ends[row]]
    }
}

/// The text of `rows` rows of `parts`.
fn text_bytes(rows: usize, parts: &[Part<'_>]) -> usize {
    let texts = (parts.iter()).filter(|(column, _)| matches!(column, WcolColumn::Utf8 { .. }));
    texts
        .map(|(column, _)| (0..rows).map(|row| column.text(row).len()).sum::<usize>())
        .sum()
}

/// Whether `column` is NULL in `row`.
fn is_null(column: &WcolColumn<'_>, row: usize) -> bool {
    (column.present().get(row)).is_some_and(|&present| present == 0)
}
