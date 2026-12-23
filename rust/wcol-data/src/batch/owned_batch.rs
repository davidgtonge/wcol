use super::values::{gather, FloatVec, IntVec};
use super::wcol_batch::{
    holds_null, pack_utf8, utf8_span, DictRef, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use crate::error::{WcolError, WcolResult};
use crate::mask::{for_each_set, SelectionMask};

/// A column of an [`OwnedWcolBatch`], by its kind: a row is NULL where `nulls` holds 0.
#[derive(Clone)]
pub enum OwnedColumn {
    I64 {
        column: u32,
        values: IntVec,
        nulls: Vec<u8>,
    },
    F64 {
        column: u32,
        values: FloatVec,
        nulls: Vec<u8>,
    },
    DictId {
        column: u32,
        ids: Vec<u32>,
        nulls: Vec<u8>,
        dict: DictionaryValues,
    },
    Utf8 {
        column: u32,
        offsets: Vec<u32>,
        bytes: Vec<u8>,
        nulls: Vec<u8>,
    },
}

impl OwnedColumn {
    /// A view of it, its slices borrowed.
    fn view(&self) -> WcolColumn<'_> {
        match self {
            OwnedColumn::I64 {
                column,
                values,
                nulls,
            } => WcolColumn::I64 {
                column: *column,
                values: values.view(),
                nulls: nulls.as_slice(),
            },
            OwnedColumn::F64 {
                column,
                values,
                nulls,
            } => WcolColumn::F64 {
                column: *column,
                values: values.view(),
                nulls: nulls.as_slice(),
            },
            OwnedColumn::DictId {
                column,
                ids,
                nulls,
                dict,
            } => WcolColumn::DictId {
                column: *column,
                ids: ids.as_slice(),
                nulls: nulls.as_slice(),
                dictionary: DictRef::Shared(dict),
            },
            OwnedColumn::Utf8 {
                column,
                offsets,
                bytes,
                nulls,
            } => WcolColumn::Utf8 {
                column: *column,
                offsets: offsets.as_slice(),
                lengths: None,
                bytes: bytes.as_slice(),
                nulls: nulls.as_slice(),
            },
        }
    }

    /// The catalog column this is.
    pub fn column(&self) -> u32 {
        match self {
            Self::I64 { column, .. }
            | Self::F64 { column, .. }
            | Self::DictId { column, .. }
            | Self::Utf8 { column, .. } => *column,
        }
    }

    /// No rows yet of `col`'s column, kind and width, with its dictionary; room for the offsets
    /// of `rows` strings.
    fn empty_like(col: &WcolColumn<'_>, rows: usize) -> Self {
        match *col {
            WcolColumn::I64 { column, values, .. } => Self::I64 {
                column,
                values: IntVec::empty_like(values),
                nulls: Vec::new(),
            },
            WcolColumn::F64 { column, values, .. } => Self::F64 {
                column,
                values: FloatVec::empty_like(values),
                nulls: Vec::new(),
            },
            WcolColumn::DictId {
                column, dictionary, ..
            } => Self::DictId {
                column,
                ids: Vec::new(),
                nulls: Vec::new(),
                dict: dictionary.keep(),
            },
            WcolColumn::Utf8 { column, .. } => Self::empty_utf8(column, rows),
        }
    }

    /// No rows yet of `col`'s column as [`Self::empty_like`] makes it, but a dictionary column
    /// as its entries' plain values, at their width: it holds no dictionary.
    fn empty_resolved(col: &WcolColumn<'_>, rows: usize) -> Self {
        let WcolColumn::DictId {
            column, dictionary, ..
        } = *col
        else {
            return Self::empty_like(col, rows);
        };
        let ints = |values| Self::I64 {
            column,
            values,
            nulls: Vec::new(),
        };
        let floats = |values| Self::F64 {
            column,
            values,
            nulls: Vec::new(),
        };
        match dictionary.as_entries() {
            Entries::Bools(_) => ints(IntVec::Bools(Vec::new())),
            Entries::Int32(_) => ints(IntVec::I32(Vec::new())),
            Entries::Int64(_) => ints(IntVec::I64(Vec::new())),
            Entries::Float(_) => floats(FloatVec::F32(Vec::new())),
            Entries::Double(_) => floats(FloatVec::F64(Vec::new())),
            Entries::Bytes(..) => Self::empty_utf8(column, rows),
        }
    }

    fn empty_utf8(column: u32, rows: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self::Utf8 {
            column,
            offsets,
            bytes: Vec::new(),
            nulls: Vec::new(),
        }
    }

    /// Emptied for `col`'s rows as [`Self::empty_resolved`] holds them, its room kept, if it
    /// already holds them so; false if not. Compares layouts without making a column.
    fn clear_resolved(&mut self, col: &WcolColumn<'_>) -> bool {
        let WcolColumn::DictId {
            column, dictionary, ..
        } = *col
        else {
            return self.clear_for(col);
        };
        let same = match (&*self, dictionary.as_entries()) {
            (Self::I64 { values, .. }, Entries::Bools(_)) => matches!(values, IntVec::Bools(_)),
            (Self::I64 { values, .. }, Entries::Int32(_)) => matches!(values, IntVec::I32(_)),
            (Self::I64 { values, .. }, Entries::Int64(_)) => matches!(values, IntVec::I64(_)),
            (Self::F64 { values, .. }, Entries::Float(_)) => matches!(values, FloatVec::F32(_)),
            (Self::F64 { values, .. }, Entries::Double(_)) => matches!(values, FloatVec::F64(_)),
            (Self::Utf8 { .. }, Entries::Bytes(..)) => true,
            _ => false,
        };
        if !same || self.column() != column {
            return false;
        }
        match self {
            Self::I64 { values, nulls, .. } => {
                nulls.clear();
                values.clear();
            }
            Self::F64 { values, nulls, .. } => {
                nulls.clear();
                values.clear();
            }
            Self::Utf8 {
                offsets,
                bytes,
                nulls,
                ..
            } => {
                offsets.clear();
                offsets.push(0);
                bytes.clear();
                nulls.clear();
            }
            Self::DictId { .. } => return false,
        }
        true
    }

    /// No rows yet of its column, kind and width, a dictionary's as [`Self::empty_resolved`]
    /// has them, with room for `rows` rows and, a string column, `strings` bytes.
    fn empty_with(&self, rows: usize, strings: usize) -> Result<Self, String> {
        let column = self.column();
        Ok(match self {
            Self::I64 { values, .. } => Self::I64 {
                column,
                values: values.with_capacity(rows),
                nulls: Vec::with_capacity(rows),
            },
            Self::F64 { values, .. } => Self::F64 {
                column,
                values: values.with_capacity(rows),
                nulls: Vec::with_capacity(rows),
            },
            Self::Utf8 { .. } => {
                // Its last offset is its largest: if that fits, every one does.
                u32::try_from(strings).map_err(|_| "a batch of text past 4 GiB")?;
                let mut offsets = Vec::with_capacity(rows + 1);
                offsets.push(0);
                Self::Utf8 {
                    column,
                    offsets,
                    bytes: Vec::with_capacity(strings),
                    nulls: Vec::with_capacity(rows),
                }
            }
            Self::DictId { .. } => {
                return Self::empty_resolved(&self.view(), 0).empty_with(rows, strings)
            }
        })
    }

    /// Bytes its buffers take on the heap, and its dictionary's entries, whoever else shares
    /// them, if `new` says they are not counted yet.
    fn heap_bytes(&self, new: &mut impl FnMut(&DictionaryValues) -> bool) -> usize {
        let bytes = |len: usize, width: usize| len * width;
        match self {
            Self::I64 { values, nulls, .. } => values.heap_bytes() + nulls.capacity(),
            Self::F64 { values, nulls, .. } => values.heap_bytes() + nulls.capacity(),
            Self::DictId {
                ids, nulls, dict, ..
            } => {
                let entries = match new(dict) {
                    true => dict.entries.byte_len() + DICTIONARY_BYTES,
                    false => 0,
                };
                bytes(ids.capacity(), size_of::<u32>()) + nulls.capacity() + entries
            }
            Self::Utf8 {
                offsets,
                bytes: data,
                nulls,
                ..
            } => bytes(offsets.capacity(), size_of::<u32>()) + data.capacity() + nulls.capacity(),
        }
    }

    /// The most a plain copy of its first `rows` rows takes, as a sort or a join makes one:
    /// eight bytes a value and one a null; a string's offset and its bytes, a dictionary
    /// string's entry included.
    fn plain_bytes(&self, rows: usize) -> usize {
        match self.text_bytes() {
            None => rows * (size_of::<i64>() + 1),
            Some(text) => rows * (size_of::<u32>() + 1) + size_of::<u32>() + text,
        }
    }

    /// The bytes of its rows' strings, a dictionary's as often as its rows have them; `None` if
    /// it holds numbers.
    fn text_bytes(&self) -> Option<usize> {
        match self {
            Self::I64 { .. } | Self::F64 { .. } => None,
            Self::Utf8 { bytes, .. } => Some(bytes.len()),
            Self::DictId {
                ids, nulls, dict, ..
            } => {
                let entries = dict.as_entries();
                let Entries::Bytes(..) = entries else {
                    return None;
                };
                let present = ids.iter().zip(nulls).filter(|(_, &present)| present != 0);
                let text = present.filter_map(|(&id, _)| entries.bytes(id as usize));
                Some(text.map(<[u8]>::len).sum())
            }
        }
    }

    /// Append `from`'s rows, whole, a dictionary's as its entries' values: a null row's is zero,
    /// or empty. Numbers of two widths are held at 64 bits.
    fn append(&mut self, from: &Self) -> Result<(), String> {
        if self.column() != from.column() {
            return Err("append of another column".to_string());
        }
        let present = match (&mut *self, from) {
            (
                Self::I64 { values, .. },
                Self::I64 {
                    values: from,
                    nulls,
                    ..
                },
            ) => {
                values.append(from.view());
                nulls
            }
            (
                Self::F64 { values, .. },
                Self::F64 {
                    values: from,
                    nulls,
                    ..
                },
            ) => {
                values.append(from.view());
                nulls
            }
            (
                Self::I64 { values, .. },
                Self::DictId {
                    ids, nulls, dict, ..
                },
            ) => {
                append_ints(values, ids, nulls, dict.as_entries())?;
                nulls
            }
            (
                Self::F64 { values, .. },
                Self::DictId {
                    ids, nulls, dict, ..
                },
            ) => {
                append_floats(values, ids, nulls, dict.as_entries())?;
                nulls
            }
            (
                Self::Utf8 { offsets, bytes, .. },
                Self::Utf8 {
                    offsets: from,
                    bytes: text,
                    nulls,
                    ..
                },
            ) => {
                let base = bytes.len();
                u32::try_from(base + text.len()).map_err(|_| "a batch of text past 4 GiB")?;
                offsets.extend(from.iter().skip(1).map(|end| base as u32 + end));
                bytes.extend_from_slice(text);
                nulls
            }
            (
                Self::Utf8 { offsets, bytes, .. },
                Self::DictId {
                    ids, nulls, dict, ..
                },
            ) => {
                append_strings(offsets, bytes, ids, nulls, dict.as_entries())?;
                nulls
            }
            _ => return Err("append of a column of another kind".to_string()),
        };
        let (Self::I64 { nulls, .. }
        | Self::F64 { nulls, .. }
        | Self::DictId { nulls, .. }
        | Self::Utf8 { nulls, .. }) = self;
        nulls.extend_from_slice(present);
        Ok(())
    }

    /// Give back the room its rows do not fill.
    fn shrink(&mut self) {
        match self {
            Self::I64 { values, nulls, .. } => {
                values.shrink();
                nulls.shrink_to_fit();
            }
            Self::F64 { values, nulls, .. } => {
                values.shrink();
                nulls.shrink_to_fit();
            }
            Self::DictId { ids, nulls, .. } => {
                ids.shrink_to_fit();
                nulls.shrink_to_fit();
            }
            Self::Utf8 {
                offsets,
                bytes,
                nulls,
                ..
            } => {
                offsets.shrink_to_fit();
                bytes.shrink_to_fit();
                nulls.shrink_to_fit();
            }
        }
    }

    /// Emptied for `col`'s rows, its room kept, if it holds `col`'s column at its kind and
    /// width; false if not. A dictionary column takes `col`'s dictionary, which the ids it
    /// gains index.
    fn clear_for(&mut self, col: &WcolColumn<'_>) -> bool {
        if self.column() != col.column() {
            return false;
        }
        match (self, *col) {
            (Self::I64 { values, nulls, .. }, WcolColumn::I64 { values: from, .. }) => {
                nulls.clear();
                values.clear_for(from)
            }
            (Self::F64 { values, nulls, .. }, WcolColumn::F64 { values: from, .. }) => {
                nulls.clear();
                values.clear_for(from)
            }
            (
                Self::DictId {
                    ids, nulls, dict, ..
                },
                WcolColumn::DictId { dictionary, .. },
            ) => {
                ids.clear();
                nulls.clear();
                *dict = dictionary.keep();
                true
            }
            (
                Self::Utf8 {
                    offsets,
                    bytes,
                    nulls,
                    ..
                },
                WcolColumn::Utf8 { .. },
            ) => {
                offsets.clear();
                offsets.push(0);
                bytes.clear();
                nulls.clear();
                true
            }
            _ => false,
        }
    }
}

/// What a dictionary holds on the heap besides its entries: its shared vectors' headers.
const DICTIONARY_BYTES: usize = 128;

/// The most a column's vectors take for its first row, besides a string's bytes: a vector's
/// least room is 4 values, or 8 of a byte (`RawVec`'s `MIN_NON_ZERO_CAP`), so 32 bytes of
/// values, 8 of nulls, and two string offsets.
const LEAST_ROOM_BYTES: usize = 64;

/// How a refill keeps a dictionary column's rows: as ids into its dictionary, or as values.
#[derive(Clone, Copy)]
enum Ids {
    Kept,
    Resolved,
}

/// Owned batch for one poll step (local WCOL edge).
#[derive(Clone, Default)]
pub struct OwnedWcolBatch {
    row_count: usize,
    dict_scope: u32,
    columns: Vec<OwnedColumn>,
    /// Set by filter; aggregate reads via [`Self::effective_selection_mask`].
    selection: Option<SelectionMask>,
}

impl OwnedWcolBatch {
    pub fn empty() -> Self {
        Self::default()
    }

    /// An empty batch with room for exactly `columns` columns, as a decoder that knows how
    /// many it reads makes one.
    pub fn with_columns(columns: usize) -> Self {
        Self {
            columns: Vec::with_capacity(columns),
            ..Self::default()
        }
    }

    /// Its columns, for a reader that takes their vectors. Its selection must keep every row.
    pub fn into_columns(self) -> Vec<OwnedColumn> {
        self.columns
    }

    pub fn clear(&mut self) {
        self.row_count = 0;
        self.columns.clear();
        self.selection = None;
    }

    pub fn set_selection_mask(&mut self, mask: SelectionMask) {
        debug_assert_eq!(mask.rows(), self.row_count);
        if mask.all_selected() {
            self.selection = None;
        } else {
            self.selection = Some(mask);
        }
    }

    pub fn selection_mask(&self) -> Option<&SelectionMask> {
        self.selection.as_ref()
    }

    pub fn effective_selection_mask(&self) -> SelectionMask {
        self.selection
            .clone()
            .unwrap_or_else(|| SelectionMask::all(self.row_count))
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn dict_scope(&self) -> u32 {
        self.dict_scope
    }

    /// Rewrite each dictionary-id column in place: `remap(column, ids, nulls, dictionary)`.
    pub fn remap_dict_ids<E>(
        &mut self,
        mut remap: impl FnMut(u32, &mut [u32], &[u8], &mut DictionaryValues) -> Result<(), E>,
    ) -> Result<(), E> {
        for col in &mut self.columns {
            if let OwnedColumn::DictId {
                column,
                ids,
                nulls,
                dict,
            } = col
            {
                remap(*column, ids, nulls, dict)?;
            }
        }
        Ok(())
    }

    /// Each column, and a dictionary column's dictionary, numbered as `to` numbers it: a
    /// column it does not number is an error.
    pub fn renumber(&mut self, to: impl Fn(u32) -> Option<u32>) -> Result<(), String> {
        for col in &mut self.columns {
            let (OwnedColumn::I64 { column, .. }
            | OwnedColumn::F64 { column, .. }
            | OwnedColumn::DictId { column, .. }
            | OwnedColumn::Utf8 { column, .. }) = col;
            *column = to(*column).ok_or_else(|| format!("no number for column {column}"))?;
            if let OwnedColumn::DictId { column, dict, .. } = col {
                dict.column = *column;
            }
        }
        Ok(())
    }

    pub fn set_scope(&mut self, scope: u32) {
        self.dict_scope = scope;
    }

    /// Move this batch and its dictionaries to `scope`. A task that reads several producers'
    /// streams keeps their scopes apart: each numbers its own from its row groups.
    pub fn rescope(&mut self, scope: u32) {
        self.dict_scope = scope;
        for col in &mut self.columns {
            if let OwnedColumn::DictId { dict, .. } = col {
                dict.scope = scope;
            }
        }
    }

    pub fn push_i64_column(&mut self, column: u32, values: Vec<i64>, nulls: Vec<u8>) {
        self.columns.push(OwnedColumn::I64 {
            column,
            values: IntVec::I64(values),
            nulls,
        });
    }

    pub fn push_f64_column(&mut self, column: u32, values: Vec<f64>, nulls: Vec<u8>) {
        self.columns.push(OwnedColumn::F64 {
            column,
            values: FloatVec::F64(values),
            nulls,
        });
    }

    pub fn push_dict_id_column(
        &mut self,
        column: u32,
        ids: Vec<u32>,
        nulls: Vec<u8>,
        dict: DictionaryValues,
    ) {
        self.columns.push(OwnedColumn::DictId {
            column,
            ids,
            nulls,
            dict,
        });
    }

    pub fn push_utf8_column(
        &mut self,
        column: u32,
        offsets: Vec<u32>,
        bytes: Vec<u8>,
        nulls: Vec<u8>,
    ) {
        self.columns.push(OwnedColumn::Utf8 {
            column,
            offsets,
            bytes,
            nulls,
        });
    }

    /// Replace the dictionary columns `columns` with their plain values.
    pub fn expand_dicts(&mut self, columns: &[u32]) -> Result<(), String> {
        for col in &mut self.columns {
            let OwnedColumn::DictId { column, ids, .. } = &*col else {
                continue;
            };
            if columns.contains(column) {
                let mut plain = col.empty_with(ids.len(), col.text_bytes().unwrap_or(0))?;
                plain.append(col)?;
                *col = plain;
            }
        }
        Ok(())
    }

    /// `other`'s columns after this batch's: the same rows, side by side, neither masked.
    /// `other` holds no dictionary ids, so its columns need none of this batch's scope.
    pub fn append_columns(&mut self, other: Self) -> Result<(), String> {
        if other.row_count != self.row_count {
            return Err("appended columns of another row count".to_string());
        }
        if self.selection.is_some() || other.selection.is_some() {
            return Err("appended columns of a masked batch".to_string());
        }
        let dictionary = |col: &OwnedColumn| matches!(col, OwnedColumn::DictId { .. });
        if other.columns.iter().any(dictionary) {
            return Err("appended columns of dictionary ids".to_string());
        }
        self.columns.extend(other.columns);
        Ok(())
    }

    /// One more row, NULL in every column: a value of zero (an empty string, id 0), not
    /// present. An empty `nulls` means every row is present, so it is filled out first.
    pub fn push_null_row(&mut self) -> Result<(), String> {
        if self.selection.is_some() {
            return Err("a NULL row pushed to a masked batch".to_string());
        }
        let rows = self.row_count;
        for col in &mut self.columns {
            let nulls = match col {
                OwnedColumn::I64 { values, nulls, .. } => {
                    match values {
                        IntVec::I64(v) => v.push(0),
                        IntVec::I32(v) => v.push(0),
                        IntVec::Bools(v) => v.push(0),
                    }
                    nulls
                }
                OwnedColumn::F64 { values, nulls, .. } => {
                    match values {
                        FloatVec::F64(v) => v.push(0.0),
                        FloatVec::F32(v) => v.push(0.0),
                    }
                    nulls
                }
                OwnedColumn::DictId { ids, nulls, .. } => {
                    ids.push(0);
                    nulls
                }
                OwnedColumn::Utf8 { offsets, nulls, .. } => {
                    let end = offsets.last().copied().unwrap_or(0);
                    offsets.resize(rows + 2, end);
                    nulls
                }
            };
            nulls.resize(rows, 1);
            nulls.push(0);
        }
        self.row_count += 1;
        Ok(())
    }

    pub fn set_row_count(&mut self, rows: usize) -> WcolResult<()> {
        for col in &self.columns {
            let len = match col {
                OwnedColumn::I64 { values, .. } => values.view().len(),
                OwnedColumn::F64 { values, .. } => values.view().len(),
                OwnedColumn::DictId { ids, .. } => ids.len(),
                OwnedColumn::Utf8 { nulls, .. } => nulls.len(),
            };
            if len != rows && rows != 0 {
                return Err(WcolError::from("misaligned batch columns"));
            }
        }
        self.row_count = rows;
        Ok(())
    }
}

impl OwnedWcolBatch {
    /// The rows of `view` that `selected` selects, mask words of its rows, or all of them
    /// without, copied into a batch with no mask. Shared dictionaries are shared, lent ones
    /// copied.
    pub fn from_view(view: &WcolBatch<'_>, selected: Option<&[u32]>) -> Result<Self, String> {
        let mut out = Self::empty();
        let Some(words) = selected else {
            out.dict_scope = view.dict_scope;
            out.columns.reserve_exact(view.columns.len());
            for col in view.columns {
                match *col {
                    WcolColumn::I64 {
                        column,
                        values,
                        nulls,
                    } => out.columns.push(OwnedColumn::I64 {
                        column,
                        values: IntVec::copy(values),
                        nulls: nulls.to_vec(),
                    }),
                    WcolColumn::F64 {
                        column,
                        values,
                        nulls,
                    } => out.columns.push(OwnedColumn::F64 {
                        column,
                        values: FloatVec::copy(values),
                        nulls: nulls.to_vec(),
                    }),
                    WcolColumn::DictId {
                        column,
                        ids,
                        nulls,
                        dictionary,
                    } => out.push_dict_id_column(
                        column,
                        ids.to_vec(),
                        nulls.to_vec(),
                        dictionary.keep(),
                    ),
                    WcolColumn::Utf8 {
                        column,
                        offsets,
                        lengths,
                        bytes,
                        nulls,
                    } => {
                        let (offsets, bytes) = pack_utf8(offsets, lengths, bytes, view.row_count);
                        out.push_utf8_column(column, offsets, bytes, nulls.to_vec());
                    }
                }
            }
            out.set_row_count(view.row_count)
                .map_err(|e| e.to_string())?;
            return Ok(out);
        };
        let mut rows = Vec::with_capacity(crate::mask::count(words) as usize);
        for_each_set(words, |row| {
            if row < view.row_count {
                rows.push(row);
            }
        });
        out.refill_from(view, &rows)?;
        Ok(out)
    }

    /// This batch's rows become rows `rows` of `src`, whatever it selects: the caller chose
    /// them. Its scope and dictionaries become `src`'s. A column keeps its room where it holds
    /// `src`'s column at the same place, kind and width, so a batch refilled again and again,
    /// as top-k refills an evicted row's, allocates only as its columns grow.
    pub fn refill_from(&mut self, src: &WcolBatch<'_>, rows: &[usize]) -> Result<(), String> {
        self.refill(src, rows, Ids::Kept)
    }

    /// This batch's rows become rows `rows` of `src` as [`Self::refill_from`] makes them, but
    /// each dictionary column's rows as its entries' values: the batch holds no dictionary,
    /// so it keeps none alive, and it may refill from one lent only for the step.
    pub fn refill_resolved(&mut self, src: &WcolBatch<'_>, rows: &[usize]) -> Result<(), String> {
        self.refill(src, rows, Ids::Resolved)
    }

    fn refill(&mut self, src: &WcolBatch<'_>, rows: &[usize], ids: Ids) -> Result<(), String> {
        if rows.iter().any(|&row| row >= src.row_count) {
            return Err("gather row out of range".to_string());
        }
        self.row_count = 0;
        self.selection = None;
        self.dict_scope = src.dict_scope;
        self.columns.truncate(src.columns.len());
        self.columns
            .reserve_exact(src.columns.len() - self.columns.len());
        for (at, col) in src.columns.iter().enumerate() {
            let empty = || match ids {
                Ids::Kept => OwnedColumn::empty_like(col, rows.len()),
                Ids::Resolved => OwnedColumn::empty_resolved(col, rows.len()),
            };
            match self.columns.get_mut(at) {
                Some(dest) => {
                    let cleared = match ids {
                        Ids::Kept => dest.clear_for(col),
                        Ids::Resolved => dest.clear_resolved(col),
                    };
                    if !cleared {
                        *dest = empty();
                    }
                }
                None => self.columns.push(empty()),
            }
        }
        self.gather(src, rows)
    }

    /// The rows of `batches`, in order, in one batch: each column's room is reserved once for
    /// all of them. Every batch has the first's columns, and no mask.
    pub fn concat(batches: &[&OwnedWcolBatch]) -> Result<Self, String> {
        let Some(first) = batches.first() else {
            return Ok(Self::empty());
        };
        let rows = batches.iter().map(|batch| batch.row_count).sum();
        let text = |at: usize| {
            let columns = batches.iter().filter_map(|batch| batch.columns.get(at));
            columns.filter_map(OwnedColumn::text_bytes).sum()
        };
        let mut out = first.empty_with(rows, text)?;
        for batch in batches {
            out.append(batch)?;
        }
        Ok(out)
    }

    /// No rows yet of its columns, dictionaries' as plain ones, with room for `rows` whose
    /// strings are as long as its own on average.
    pub fn with_room(&self, rows: usize) -> Result<Self, String> {
        let text = |at: usize| {
            let text = self.columns[at].text_bytes().unwrap_or(0);
            text.saturating_mul(rows) / self.row_count.max(1)
        };
        self.empty_with(rows, text)
    }

    fn empty_with(&self, rows: usize, text: impl Fn(usize) -> usize) -> Result<Self, String> {
        let columns = self.columns.iter().enumerate();
        Ok(Self {
            dict_scope: self.dict_scope,
            columns: columns
                .map(|(at, column)| column.empty_with(rows, text(at)))
                .collect::<Result<_, _>>()?,
            ..Self::empty()
        })
    }

    /// Append `from`'s rows, whole columns at a time, to a batch of the same columns that holds
    /// no dictionary: theirs arrive as their entries' values.
    pub fn append(&mut self, from: &Self) -> Result<(), String> {
        if self.selection.is_some() || from.selection.is_some() {
            return Err("append of a masked batch".to_string());
        }
        if self.columns.len() != from.columns.len() {
            return Err("append of other columns".to_string());
        }
        for (column, from) in self.columns.iter_mut().zip(&from.columns) {
            column.append(from)?;
        }
        self.row_count += from.row_count;
        Ok(())
    }

    /// Give back the room its rows do not fill.
    pub fn shrink(&mut self) {
        self.columns.iter_mut().for_each(OwnedColumn::shrink);
    }

    /// The most a plain copy of its rows takes: what [`Self::append`] adds.
    pub fn plain_bytes(&self) -> usize {
        let bytes = |column: &OwnedColumn| column.plain_bytes(self.row_count);
        self.columns.iter().map(bytes).sum()
    }

    /// Bytes its buffers take on the heap, and the dictionaries its columns hold, each in full
    /// whoever shares it: what holding it keeps alive, at most.
    pub fn heap_bytes(&self) -> usize {
        self.heap_bytes_counting(|_| true)
    }

    /// [`Self::heap_bytes`] with only the dictionaries `new` says are not counted yet: what
    /// holding it adds to holding batches that may share them.
    pub fn heap_bytes_counting(&self, mut new: impl FnMut(&DictionaryValues) -> bool) -> usize {
        self.heap_bytes_besides_columns()
            + self
                .columns
                .iter()
                .map(|col| col.heap_bytes(&mut new))
                .sum::<usize>()
    }

    /// Its list of columns and its selection mask.
    fn heap_bytes_besides_columns(&self) -> usize {
        let mask = self.selection.as_ref().and_then(SelectionMask::words);
        self.columns.capacity() * size_of::<OwnedColumn>() + mask.map_or(0, size_of_val)
    }

    /// The most refilling a batch with row `row` of `view` ([`Self::refill_resolved`]) adds
    /// to its heap: in each column, the column itself, its vectors' least room and the row's
    /// string.
    pub fn row_heap_bound(view: &WcolBatch<'_>, row: usize) -> usize {
        view.columns
            .iter()
            .map(|col| {
                let string = match *col {
                    WcolColumn::Utf8 {
                        offsets,
                        lengths,
                        bytes,
                        ..
                    } => utf8_span(offsets, lengths, bytes, row).len(),
                    WcolColumn::DictId {
                        ids, dictionary, ..
                    } => dictionary
                        .as_entries()
                        .bytes(ids[row] as usize)
                        .map_or(0, <[u8]>::len),
                    WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => 0,
                };
                size_of::<OwnedColumn>() + LEAST_ROOM_BYTES + string
            })
            .sum()
    }

    /// The text of the rows of `view` that `selected` selects (mask words of its rows; all
    /// without): each string column's values, and each byte dictionary column's entries. What
    /// a copy of them ([`Self::from_view`]) holds past their offsets, ids and nulls, or holds
    /// once a row stream sends their ids as plain values ([`Self::expand_dicts`]). Computed
    /// before the copy, so its room can be asked for first.
    pub fn text_bytes(view: &WcolBatch<'_>, selected: Option<&[u32]>) -> usize {
        let rows = view.row_count;
        let text = |col: &WcolColumn<'_>| -> usize {
            match selected {
                None => (0..rows).map(|row| col.text(row).len()).sum(),
                Some(words) => {
                    let mut sum = 0;
                    for_each_set(words, |row| {
                        sum += if row < rows { col.text(row).len() } else { 0 }
                    });
                    sum
                }
            }
        };
        view.columns
            .iter()
            .filter(|col| match col {
                WcolColumn::Utf8 { .. } => true,
                WcolColumn::DictId { dictionary, .. } => {
                    matches!(dictionary.as_entries(), Entries::Bytes(..))
                }
                WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => false,
            })
            .map(text)
            .sum()
    }

    /// What holding it takes until its rows are gathered into plain columns with other batches',
    /// a column at a time, each let go once it is copied ([`Self::drop_last_column`]): each
    /// column as it is or as its plain copy, whichever is more, and the widest one's copy
    /// besides. `new` says which dictionaries are not counted yet
    /// ([`Self::heap_bytes_counting`]).
    pub fn gather_bytes(&self, mut new: impl FnMut(&DictionaryValues) -> bool) -> usize {
        let (mut held, mut widest) = (self.heap_bytes_besides_columns(), 0);
        for col in &self.columns {
            let plain = col.plain_bytes(self.row_count);
            held += col.heap_bytes(&mut new).max(plain);
            widest = widest.max(plain);
        }
        held + widest
    }

    /// A view of its last column.
    pub fn last_column(&self) -> Option<WcolColumn<'_>> {
        self.columns.last().map(OwnedColumn::view)
    }

    /// Let its last column go, with its hold on a dictionary: its rows were copied elsewhere.
    pub fn drop_last_column(&mut self) {
        self.columns.pop();
    }

    /// Append rows `rows` of `view`, all in range, column by column: each column's room is
    /// reserved once, for every row it gains. Columns pair by place, as a view may hold one
    /// column twice.
    fn gather(&mut self, view: &WcolBatch<'_>, rows: &[usize]) -> Result<(), String> {
        let ids = self.columns.iter().map(OwnedColumn::column);
        if !ids.eq(view.columns.iter().map(WcolColumn::column)) {
            return Err("gather of other columns".to_string());
        }
        for (dest, col) in self.columns.iter_mut().zip(view.columns) {
            match (dest, *col) {
                (
                    OwnedColumn::I64 { values, nulls, .. },
                    WcolColumn::I64 {
                        values: from,
                        nulls: present,
                        ..
                    },
                ) => {
                    values.gather(from, rows);
                    gather(nulls, present, rows);
                }
                (
                    OwnedColumn::F64 { values, nulls, .. },
                    WcolColumn::F64 {
                        values: from,
                        nulls: present,
                        ..
                    },
                ) => {
                    values.gather(from, rows);
                    gather(nulls, present, rows);
                }
                (
                    OwnedColumn::DictId { ids, nulls, .. },
                    WcolColumn::DictId {
                        ids: from,
                        nulls: present,
                        ..
                    },
                ) => {
                    gather(ids, from, rows);
                    gather(nulls, present, rows);
                }
                (
                    dest,
                    WcolColumn::DictId {
                        ids: from,
                        nulls: present,
                        dictionary,
                        ..
                    },
                ) => gather_resolved(dest, from, present, dictionary.as_entries(), rows)?,
                (
                    OwnedColumn::Utf8 {
                        offsets,
                        bytes,
                        nulls,
                        ..
                    },
                    WcolColumn::Utf8 {
                        offsets: from,
                        lengths,
                        bytes: data,
                        nulls: present,
                        ..
                    },
                ) => {
                    let span = |row| utf8_span(from, lengths, data, row);
                    let len: usize = rows.iter().map(|&row| span(row).len()).sum();
                    // The last offset is the largest: if it fits, every one does.
                    u32::try_from(bytes.len() + len).map_err(|_| "utf8 gather overflow")?;
                    // Exact: a refilled row's room is what its string needs, as a top-k counts
                    // it, not a doubling.
                    bytes.reserve_exact(len);
                    offsets.reserve(rows.len());
                    for &row in rows {
                        bytes.extend_from_slice(span(row));
                        offsets.push(bytes.len() as u32);
                    }
                    gather(nulls, present, rows);
                }
                _ => return Err("gather column type mismatch".to_string()),
            }
        }
        let next = self.row_count + rows.len();
        self.set_row_count(next).map_err(|e| e.to_string())
    }

    /// Build a batch view whose column slices borrow `self`, its columns in `out`, which is
    /// borrowed only as long as the view: a caller can keep it to reuse its room.
    pub fn view_with<'a, 'b>(&'a self, out: &'b mut Vec<WcolColumn<'a>>) -> WcolBatch<'b> {
        out.clear();
        out.extend(self.columns.iter().map(OwnedColumn::view));
        WcolBatch {
            row_count: self.row_count,
            dict_scope: self.dict_scope,
            columns: out.as_slice(),
        }
    }
}

/// Append rows `rows` of a dictionary column, `ids` and `present`, to `dest`, a plain column
/// of its `entries`' kind and width, as their values: a null row's is zero, or empty.
fn gather_resolved(
    dest: &mut OwnedColumn,
    ids: &[u32],
    present: &[u8],
    entries: Entries<'_>,
    rows: &[usize],
) -> Result<(), String> {
    let missing = |row: usize| format!("dictionary id {} out of range", ids[row]);
    let int = |row: usize| match present[row] {
        0 => Ok(0),
        _ => entries.int(ids[row] as usize).ok_or_else(|| missing(row)),
    };
    let float = |row: usize| match present[row] {
        0 => Ok(0.0),
        _ => entries.float(ids[row] as usize).ok_or_else(|| missing(row)),
    };
    match (dest, entries) {
        (
            OwnedColumn::I64 { values, nulls, .. },
            Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_),
        ) => {
            for &row in rows {
                // Each entry fits the width its column was made at for these entries.
                match values {
                    IntVec::I64(v) => v.push(int(row)?),
                    IntVec::I32(v) => v.push(int(row)? as i32),
                    IntVec::Bools(v) => v.push(int(row)? as u8),
                }
            }
            gather(nulls, present, rows);
        }
        (OwnedColumn::F64 { values, nulls, .. }, Entries::Float(_) | Entries::Double(_)) => {
            for &row in rows {
                match values {
                    FloatVec::F64(v) => v.push(float(row)?),
                    FloatVec::F32(v) => v.push(float(row)? as f32),
                }
            }
            gather(nulls, present, rows);
        }
        (
            OwnedColumn::Utf8 {
                offsets,
                bytes,
                nulls,
                ..
            },
            Entries::Bytes(..),
        ) => {
            let span = |row: usize| match present[row] {
                0 => Ok(&[][..]),
                _ => entries.bytes(ids[row] as usize).ok_or_else(|| missing(row)),
            };
            let mut len = 0usize;
            for &row in rows {
                len += span(row)?.len();
            }
            u32::try_from(bytes.len() + len).map_err(|_| "utf8 gather overflow")?;
            bytes.reserve_exact(len);
            offsets.reserve(rows.len());
            for &row in rows {
                bytes.extend_from_slice(span(row)?);
                offsets.push(bytes.len() as u32);
            }
            gather(nulls, present, rows);
        }
        _ => return Err("gather column type mismatch".to_string()),
    }
    Ok(())
}

/// Append each row's entry of a dictionary of integers.
fn append_ints(
    to: &mut IntVec,
    ids: &[u32],
    nulls: &[u8],
    entries: Entries<'_>,
) -> Result<(), String> {
    match (&mut *to, entries) {
        (IntVec::Bools(to), Entries::Bools(e)) => append_ids(to, ids, nulls, e, |[b]| b),
        (IntVec::I32(to), Entries::Int32(e)) => append_ids(to, ids, nulls, e, i32::from_le_bytes),
        (IntVec::I64(to), Entries::Int64(e)) => append_ids(to, ids, nulls, e, i64::from_le_bytes),
        (IntVec::I64(to), Entries::Int32(e)) => {
            append_ids(to, ids, nulls, e, |b| i32::from_le_bytes(b).into())
        }
        (IntVec::I64(to), Entries::Bools(e)) => append_ids(to, ids, nulls, e, |[b]| b.into()),
        (_, Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_)) => {
            to.widen();
            append_ints(to, ids, nulls, entries)
        }
        _ => Err("append of a column of another kind".to_string()),
    }
}

/// Append each row's entry of a dictionary of floats.
fn append_floats(
    to: &mut FloatVec,
    ids: &[u32],
    nulls: &[u8],
    entries: Entries<'_>,
) -> Result<(), String> {
    match (&mut *to, entries) {
        (FloatVec::F32(to), Entries::Float(e)) => append_ids(to, ids, nulls, e, f32::from_le_bytes),
        (FloatVec::F64(to), Entries::Double(e)) => {
            append_ids(to, ids, nulls, e, f64::from_le_bytes)
        }
        (FloatVec::F64(to), Entries::Float(e)) => {
            append_ids(to, ids, nulls, e, |b| f32::from_le_bytes(b).into())
        }
        (FloatVec::F32(_), Entries::Double(_)) => {
            to.widen();
            append_floats(to, ids, nulls, entries)
        }
        _ => Err("append of a column of another kind".to_string()),
    }
}

/// Append each row's string of a dictionary, and its end; a null row's is empty.
fn append_strings(
    offsets: &mut Vec<u32>,
    bytes: &mut Vec<u8>,
    ids: &[u32],
    nulls: &[u8],
    entries: Entries<'_>,
) -> Result<(), String> {
    let Entries::Bytes(..) = entries else {
        return Err("append of a column of another kind".to_string());
    };
    offsets.reserve(ids.len());
    for (&id, &present) in ids.iter().zip(nulls) {
        if present != 0 {
            let entry = entries.bytes(id as usize);
            bytes.extend_from_slice(
                entry.ok_or_else(|| format!("dictionary id {id} out of range"))?,
            );
        }
        offsets.push(bytes.len() as u32);
    }
    // The last offset is the largest: if it fits, every one does.
    u32::try_from(bytes.len()).map_err(|_| "a batch of text past 4 GiB")?;
    Ok(())
}

/// Append each row's entry of `entries`, `N` little-endian bytes each that `read` reads; a
/// null row's is the default.
fn append_ids<const N: usize, T: Default>(
    to: &mut Vec<T>,
    ids: &[u32],
    nulls: &[u8],
    entries: &[u8],
    read: impl Fn([u8; N]) -> T,
) -> Result<(), String> {
    let entries = entries.as_chunks::<N>().0;
    // Most batches have no NULL and every id in range, which one look at the whole batch tells:
    // then no row is checked by itself.
    let greatest = ids.iter().fold(0, |greatest, &id| id.max(greatest));
    if (greatest as usize) < entries.len() && nulls.len() == ids.len() && !holds_null(nulls) {
        to.extend(ids.iter().map(|&id| read(entries[id as usize])));
        return Ok(());
    }
    to.reserve(ids.len());
    for (&id, &present) in ids.iter().zip(nulls) {
        if present == 0 {
            to.push(T::default());
            continue;
        }
        let entry = entries.get(id as usize).ok_or_else(|| {
            format!(
                "dictionary id {id} out of range ({} entries)",
                entries.len()
            )
        })?;
        to.push(read(*entry));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DictEntries, Entry, FloatValues, IntValues};
    use std::sync::Arc;

    /// A column of a row stream is a dictionary's ids in one frame and plain values in the next,
    /// of another width: both join one batch, whichever comes first.
    #[test]
    fn a_dictionarys_rows_and_plain_ones_append_to_one_batch() {
        let nulls = || vec![1, 0, 1];
        let entries = [5i32, -6].iter().flat_map(|v| v.to_le_bytes()).collect();
        let dict = DictionaryValues {
            scope: 0,
            column: 7,
            entries: DictEntries::Int32(Arc::new(entries)),
        };
        let mut ids = OwnedWcolBatch::empty();
        ids.push_dict_id_column(7, vec![1, 9, 0], nulls(), dict);
        ids.set_row_count(3).unwrap();
        let mut plain = OwnedWcolBatch::empty();
        plain.push_i64_column(7, vec![1 << 40, 0, 3], nulls());
        plain.set_row_count(3).unwrap();
        let values = |batches: [&OwnedWcolBatch; 2]| {
            let mut all = batches[0].with_room(1).unwrap();
            for batch in batches {
                all.append(batch).unwrap();
            }
            assert_eq!(all.row_count(), 6);
            match all.into_columns().remove(0) {
                OwnedColumn::I64 { values, nulls, .. } => (values, nulls),
                _ => panic!("an integer column"),
            }
        };
        let present = [nulls(), nulls()].concat();
        let (small, large) = ([-6, 0, 5], [1 << 40, 0, 3]);
        let wide = |rows: [[i64; 3]; 2]| (IntVec::I64(rows.concat()), present.clone());
        assert_eq!(values([&ids, &plain]), wide([small, large]));
        assert_eq!(values([&plain, &ids]), wide([large, small]));
        // One width stays as it is.
        let narrow = IntVec::I32(vec![-6, 0, 5, -6, 0, 5]);
        assert_eq!(values([&ids, &ids]), (narrow, present.clone()));
    }

    /// A view that holds one column twice, as `SELECT a AS x, a AS y` does, gives both.
    #[test]
    fn a_column_held_twice_is_copied_twice() {
        let column = WcolColumn::I64 {
            column: 3,
            values: crate::IntValues::I32(&[5, 6, 7]),
            nulls: &[1, 0, 1],
        };
        let view = WcolBatch {
            row_count: 3,
            dict_scope: 0,
            columns: &[column, column],
        };
        let mut views = Vec::new();
        let rows = OwnedWcolBatch::from_view(&view, Some(&[0b110])).unwrap();
        let rows = OwnedWcolBatch::concat(&[&rows, &rows]).unwrap();
        for column in rows.view_with(&mut views).columns {
            let WcolColumn::I64 { values, nulls, .. } = *column else {
                panic!("an integer column")
            };
            assert_eq!(nulls, [0, 1, 0, 1]);
            assert_eq!((values.get(1), values.get(3)), (7, 7));
        }
        assert_eq!(views.len(), 2);
    }

    /// Rows copied from a view, all of them or the selected ones, keep their width, and a
    /// numeric dictionary expands at its entries' width: an owned batch widens a column only to
    /// hold rows of two widths.
    #[test]
    fn copies_and_expansions_keep_the_physical_width() {
        use crate::{DictEntries, FloatValues, IntValues};
        let int32 = [5i32, -6, 7];
        let float32 = [0.5f32, -1.0, 2.25];
        let bools = [1u8, 0, 1];
        let nulls = [1u8, 1, 0];
        let columns = [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I32(&int32),
                nulls: &nulls,
            },
            WcolColumn::F64 {
                column: 1,
                values: FloatValues::F32(&float32),
                nulls: &nulls,
            },
            WcolColumn::I64 {
                column: 2,
                values: IntValues::Bools(&bools),
                nulls: &nulls,
            },
        ];
        let view = WcolBatch {
            row_count: 3,
            dict_scope: 0,
            columns: &columns,
        };
        for (selected, rows) in [(None, 0..3), (Some(&[0b110][..]), 1..3)] {
            let out = OwnedWcolBatch::from_view(&view, selected).unwrap();
            let mut buf = Vec::new();
            let got = out.view_with(&mut buf);
            let want = columns.map(|column| match column {
                WcolColumn::I64 { column, values, .. } => WcolColumn::I64 {
                    column,
                    values: values.slice(rows.clone()),
                    nulls: &nulls[rows.clone()],
                },
                WcolColumn::F64 { column, values, .. } => WcolColumn::F64 {
                    column,
                    values: values.slice(rows.clone()),
                    nulls: &nulls[rows.clone()],
                },
                other => other,
            });
            assert_eq!(got.columns, want);
        }

        let entries: Vec<u8> = [10i32, -20].iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut batch = OwnedWcolBatch::empty();
        let dict = DictionaryValues {
            scope: 0,
            column: 4,
            entries: DictEntries::Int32(Arc::new(entries)),
        };
        batch.push_dict_id_column(4, vec![1, 0, 1], nulls.to_vec(), dict);
        batch.set_row_count(3).unwrap();
        batch.expand_dicts(&[4]).unwrap();
        let mut buf = Vec::new();
        let WcolColumn::I64 { values, .. } = batch.view_with(&mut buf).columns[0] else {
            panic!("an expanded integer column");
        };
        assert_eq!(values, IntValues::I32(&[-20, 10, 0]));
    }

    /// A view's rows that mask words select are copied in order, text with its offsets, and a
    /// shared dictionary is shared, not copied.
    #[test]
    fn from_view_copies_the_rows_its_words_select() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![10, 11, 12, 13], vec![1, 1, 0, 1]);
        let dictionary = DictionaryValues {
            scope: 2,
            column: 1,
            entries: DictEntries::byte_arrays(&[b"a", b"b"]),
        };
        batch.push_dict_id_column(1, vec![0, 1, 1, 0], vec![1; 4], dictionary);
        batch.push_utf8_column(
            2,
            vec![0, 1, 3, 6, 10],
            b"abbcccdddd".to_vec(),
            vec![1, 0, 1, 1],
        );
        batch.set_row_count(4).unwrap();
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let out = OwnedWcolBatch::from_view(&view, Some(&[0b1010])).unwrap();
        let mut out_columns = Vec::new();
        let out_view = out.view_with(&mut out_columns);
        assert_eq!(out_view.row_count, 2);
        let WcolColumn::I64 { values, .. } = out_view.columns[0] else {
            panic!("{:?}", out_view.columns[0]);
        };
        assert_eq!(values, crate::IntValues::I64(&[11, 13]));
        let WcolColumn::Utf8 {
            offsets,
            lengths: None,
            bytes,
            nulls,
            ..
        } = out_view.columns[2]
        else {
            panic!("{:?}", out_view.columns[2]);
        };
        assert_eq!(
            (offsets, bytes, nulls),
            (&[0, 2, 6][..], &b"bbdddd"[..], &[0, 1][..])
        );
        let (
            WcolColumn::DictId {
                dictionary: kept, ..
            },
            WcolColumn::DictId { dictionary, .. },
        ) = (out_view.columns[1], view.columns[1])
        else {
            panic!("dictionary columns");
        };
        let bytes = |dictionary: DictRef<'_>| match dictionary {
            DictRef::Shared(values) => match &values.entries {
                DictEntries::Bytes { bytes, .. } => Arc::as_ptr(bytes),
                _ => panic!("byte entries"),
            },
            DictRef::Lent { .. } => panic!("an owned batch shares its dictionaries"),
        };
        assert_eq!(bytes(kept), bytes(dictionary));
    }

    /// The text of a view's selected rows, counted before they are copied, is what their copy
    /// holds of strings, exactly, lent from a page or packed, and what expanding its dictionary
    /// ids to plain values adds.
    #[test]
    fn a_copy_holds_exactly_the_text_counted_before_it() {
        let page = b"https://example.com/onetwothree";
        let (starts, lengths) = ([0u32, 8, 20, 0], [8u32, 12, 11, 0]);
        let nulls = [1u8, 1, 1, 0];
        let dictionary = DictionaryValues {
            scope: 0,
            column: 1,
            entries: DictEntries::byte_arrays(&[&b"short"[..], &b"a longer entry"[..]]),
        };
        // A NULL row's id indexes nothing.
        let ids = [1u32, 0, 1, 7];
        let columns = [
            WcolColumn::Utf8 {
                column: 0,
                offsets: &starts,
                lengths: Some(&lengths),
                bytes: page,
                nulls: &nulls,
            },
            WcolColumn::DictId {
                column: 1,
                ids: &ids,
                nulls: &nulls,
                dictionary: DictRef::Shared(&dictionary),
            },
        ];
        let view = WcolBatch {
            row_count: 4,
            dict_scope: 0,
            columns: &columns,
        };
        let strings = |batch: &OwnedWcolBatch, at: usize| match &batch.columns[at] {
            OwnedColumn::Utf8 { bytes, .. } => (bytes.len(), bytes.capacity()),
            _ => panic!("a string column"),
        };
        for (selected, text, entries) in [(None, 31, 33), (Some(&[0b0110][..]), 23, 19)] {
            assert_eq!(OwnedWcolBatch::text_bytes(&view, selected), text + entries);
            let mut copy = OwnedWcolBatch::from_view(&view, selected).unwrap();
            assert_eq!(strings(&copy, 0), (text, text));
            copy.expand_dicts(&[1]).unwrap();
            assert_eq!(strings(&copy, 1), (entries, entries));
        }
    }

    /// A refilled batch holds only its new rows, under their dictionary and scope. A column of
    /// the same kind and width keeps its room; one whose kind changed is built again.
    #[test]
    fn a_refill_keeps_each_column_s_room_and_takes_the_new_dictionary() {
        let source = |scope: u32, words: &[&[u8]], text: bool| {
            let mut batch = OwnedWcolBatch::empty();
            batch.set_scope(scope);
            batch.push_i64_column(0, vec![10 + i64::from(scope), 20], vec![1, 0]);
            let dictionary = DictionaryValues {
                scope,
                column: 1,
                entries: DictEntries::byte_arrays(words),
            };
            batch.push_dict_id_column(1, vec![1, 0], vec![1, 1], dictionary);
            match text {
                true => batch.push_utf8_column(2, vec![0, 3, 5], b"abcde".to_vec(), vec![1, 1]),
                false => batch.push_i64_column(2, vec![7, 8], vec![1, 1]),
            }
            batch.set_row_count(2).unwrap();
            batch
        };
        let room = |batch: &OwnedWcolBatch| {
            let mut columns = Vec::new();
            let view = batch.view_with(&mut columns);
            let WcolColumn::I64 { values, .. } = view.columns[0] else {
                panic!("{:?}", view.columns[0]);
            };
            let crate::IntValues::I64(values) = values else {
                panic!("{values:?}");
            };
            values.as_ptr()
        };
        let first = source(3, &[b"x", b"y"], true);
        let mut batch = OwnedWcolBatch::empty();
        batch
            .refill_from(&first.view_with(&mut Vec::new()), &[0])
            .unwrap();
        let kept = room(&batch);

        let second = source(4, &[b"p", b"q"], false);
        batch
            .refill_from(&second.view_with(&mut Vec::new()), &[1])
            .unwrap();
        assert_eq!(room(&batch), kept, "the same column keeps its room");
        assert_eq!((batch.row_count(), batch.dict_scope()), (1, 4));
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let WcolColumn::DictId {
            ids, dictionary, ..
        } = view.columns[1]
        else {
            panic!("{:?}", view.columns[1]);
        };
        assert_eq!(ids, &[0]);
        assert_eq!(dictionary.as_entries().get(0), Some(Entry::Bytes(b"p")));
        let WcolColumn::I64 { values, nulls, .. } = view.columns[2] else {
            panic!("text became numbers: {:?}", view.columns[2]);
        };
        assert_eq!((values, nulls), (crate::IntValues::I64(&[8]), &[1][..]));
        let WcolColumn::I64 { values, nulls, .. } = view.columns[0] else {
            panic!("{:?}", view.columns[0]);
        };
        assert_eq!((values, nulls), (crate::IntValues::I64(&[20]), &[0][..]));
    }

    /// An INT32 column's rows are held at 32 bits where a page had a dictionary and at 64 where
    /// it had none, and a FLOAT's likewise: together they are at 64, whichever comes first.
    #[test]
    fn rows_with_a_dictionary_and_without_concatenate_at_64_bits() {
        let resolved = |entries: DictEntries| {
            let dict = DictionaryValues {
                scope: 1,
                column: 0,
                entries,
            };
            let mut ids = OwnedWcolBatch::empty();
            ids.push_dict_id_column(0, vec![1, 9, 0], vec![1, 0, 1], dict);
            ids.set_row_count(3).unwrap();
            let mut rows = OwnedWcolBatch::empty();
            rows.refill_resolved(&ids.view_with(&mut Vec::new()), &[0, 1, 2])
                .unwrap();
            rows
        };
        let plain = |push: &dyn Fn(&mut OwnedWcolBatch)| {
            let mut rows = OwnedWcolBatch::empty();
            push(&mut rows);
            rows.set_row_count(2).unwrap();
            rows
        };
        let both = |a: &OwnedWcolBatch, b: &OwnedWcolBatch| {
            [[a, b], [b, a]].map(|rows| OwnedWcolBatch::concat(&rows).unwrap())
        };
        let nulls: [&[u8]; 2] = [&[1, 0, 1, 1, 0], &[1, 0, 1, 0, 1]];

        let int32 = [7i32, -5].iter().flat_map(|v| v.to_le_bytes()).collect();
        let ints = both(
            &resolved(DictEntries::Int32(Arc::new(int32))),
            &plain(&|rows| rows.push_i64_column(0, vec![1 << 40, 0], vec![1, 0])),
        );
        let want = [[-5, 0, 7, 1 << 40, 0], [1 << 40, 0, -5, 0, 7]];
        for ((rows, want), nulls) in ints.iter().zip(&want).zip(nulls) {
            let want = WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(want),
                nulls,
            };
            assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
        }

        let float = [2f32, 0.5].iter().flat_map(|v| v.to_le_bytes()).collect();
        let floats = both(
            &resolved(DictEntries::Float(Arc::new(float))),
            &plain(&|rows| rows.push_f64_column(0, vec![0.1, 0.0], vec![1, 0])),
        );
        let want = [[0.5, 0.0, 2.0, 0.1, 0.0], [0.1, 0.0, 0.5, 0.0, 2.0]];
        for ((rows, want), nulls) in floats.iter().zip(&want).zip(nulls) {
            let want = WcolColumn::F64 {
                column: 0,
                values: FloatValues::F64(want),
                nulls,
            };
            assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
        }
    }

    /// A resolved refill copies its row out of the row's dictionary, keeping none alive, and
    /// adds at most the row's bound to the heap; such rows concatenate into one plain batch, in
    /// the order given, its room exact.
    #[test]
    fn resolved_rows_keep_no_dictionary_and_concatenate_in_order() {
        let dictionary = DictionaryValues {
            scope: 1,
            column: 1,
            entries: DictEntries::byte_arrays(&[&b"short"[..], b"a longer string"]),
        };
        let mut source = OwnedWcolBatch::empty();
        source.push_i64_column(0, vec![1, 2, 3], vec![1, 0, 1]);
        source.push_dict_id_column(1, vec![1, 0, 1], vec![1, 1, 0], dictionary);
        source.push_utf8_column(2, vec![0, 2, 2, 5], b"abcde".to_vec(), vec![1, 1, 1]);
        source.set_row_count(3).unwrap();
        let mut columns = Vec::new();
        let view = source.view_with(&mut columns);
        let rows: Vec<OwnedWcolBatch> = [2, 0, 1]
            .into_iter()
            .map(|row| {
                let mut kept = OwnedWcolBatch::empty();
                let before = kept.heap_bytes();
                kept.refill_resolved(&view, &[row]).unwrap();
                let grew = kept.heap_bytes() - before;
                assert!(
                    grew <= OwnedWcolBatch::row_heap_bound(&view, row),
                    "row {row}"
                );
                kept
            })
            .collect();
        let all = OwnedWcolBatch::concat(&rows.iter().collect::<Vec<_>>()).unwrap();
        // Refilled with a row that fits, a batch keeps each column's room.
        let mut kept = OwnedWcolBatch::empty();
        kept.refill_resolved(&view, &[0]).unwrap();
        let room = kept.heap_bytes();
        kept.refill_resolved(&view, &[1]).unwrap();
        assert_eq!(kept.heap_bytes(), room);

        let mut want = OwnedWcolBatch::empty();
        want.push_i64_column(0, vec![3, 1, 2], vec![1, 1, 0]);
        let strings = b"a longer stringshort".to_vec();
        want.push_utf8_column(1, vec![0, 0, 15, 20], strings, vec![0, 1, 1]);
        want.push_utf8_column(2, vec![0, 3, 5, 5], b"cdeab".to_vec(), vec![1, 1, 1]);
        want.set_row_count(3).unwrap();
        let (mut got_columns, mut want_columns) = (Vec::new(), Vec::new());
        assert_eq!(
            all.view_with(&mut got_columns).columns,
            want.view_with(&mut want_columns).columns
        );
        let plain = |col: &OwnedColumn| col.plain_bytes(all.row_count());
        let columns: usize = all.columns.iter().map(plain).sum();
        assert_eq!(all.heap_bytes(), all.heap_bytes_besides_columns() + columns);
        // Gathered, it holds the widest column's copy besides.
        let widest = all.columns.iter().map(plain).max().unwrap();
        assert_eq!(all.gather_bytes(|_| true), all.heap_bytes() + widest);
        let mut rest = all.clone();
        assert_eq!(rest.last_column(), want.last_column());
        rest.drop_last_column();
        let kept = rest.columns.len();
        assert_eq!(
            rest.view_with(&mut got_columns).columns,
            &want.view_with(&mut want_columns).columns[..kept]
        );
    }
}
