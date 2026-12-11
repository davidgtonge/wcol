use super::values::{gather, FloatVec, IntVec};
use super::wcol_batch::{
    pack_utf8, utf8_span, DictRef, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use crate::error::{WcolError, WcolResult};
use crate::mask::{for_each_set, SelectionMask};

#[derive(Clone)]
enum OwnedColumn {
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
    fn column(&self) -> u32 {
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
            WcolColumn::Utf8 { column, .. } => {
                let mut offsets = Vec::with_capacity(rows + 1);
                offsets.push(0);
                Self::Utf8 {
                    column,
                    offsets,
                    bytes: Vec::new(),
                    nulls: Vec::new(),
                }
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
            let OwnedColumn::DictId {
                column,
                ids,
                nulls,
                dict,
            } = col
            else {
                continue;
            };
            if !columns.contains(column) {
                continue;
            }
            let (column, nulls) = (*column, std::mem::take(nulls));
            // A null row's id is not an index; it expands to zero (or an empty string). Numbers
            // stay at their entries' width.
            let entries = dict.as_entries();
            let ints = |values, nulls| OwnedColumn::I64 {
                column,
                values,
                nulls,
            };
            let floats = |values, nulls| OwnedColumn::F64 {
                column,
                values,
                nulls,
            };
            let expanded = match entries {
                Entries::Bools(e) => {
                    let values = expand_ids(ids, &nulls, e, |[b]| b)?;
                    ints(IntVec::Bools(values), nulls)
                }
                Entries::Int32(e) => {
                    let values = expand_ids(ids, &nulls, e, i32::from_le_bytes)?;
                    ints(IntVec::I32(values), nulls)
                }
                Entries::Int64(e) => {
                    let values = expand_ids(ids, &nulls, e, i64::from_le_bytes)?;
                    ints(IntVec::I64(values), nulls)
                }
                Entries::Float(e) => {
                    let values = expand_ids(ids, &nulls, e, f32::from_le_bytes)?;
                    floats(FloatVec::F32(values), nulls)
                }
                Entries::Double(e) => {
                    let values = expand_ids(ids, &nulls, e, f64::from_le_bytes)?;
                    floats(FloatVec::F64(values), nulls)
                }
                Entries::Bytes(..) => {
                    let (offsets, bytes) = expand_byte_ids(ids, &nulls, entries)?;
                    OwnedColumn::Utf8 {
                        column,
                        offsets,
                        bytes,
                        nulls,
                    }
                }
            };
            *col = expanded;
        }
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
            match self.columns.get_mut(at) {
                Some(dest) => {
                    if !dest.clear_for(col) {
                        *dest = OwnedColumn::empty_like(col, rows.len());
                    }
                }
                None => self.columns.push(OwnedColumn::empty_like(col, rows.len())),
            }
        }
        self.gather(src, rows)
    }

    /// Append rows `rows` of `view`, all in range, column by column: each column's room is
    /// reserved once, for every row it gains.
    fn gather(&mut self, view: &WcolBatch<'_>, rows: &[usize]) -> Result<(), String> {
        for col in view.columns {
            let dest = self
                .columns
                .iter_mut()
                .find(|dest| dest.column() == col.column())
                .ok_or("gather column id mismatch")?;
            match (dest, *col) {
                (
                    OwnedColumn::I64 { values, nulls, .. },
                    WcolColumn::I64 {
                        values: from,
                        nulls: present,
                        ..
                    },
                ) => {
                    values.gather(from, rows)?;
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
                    values.gather(from, rows)?;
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
                    bytes.reserve(len);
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
        for col in &self.columns {
            out.push(match col {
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
            });
        }
        WcolBatch {
            row_count: self.row_count,
            dict_scope: self.dict_scope,
            columns: out.as_slice(),
        }
    }
}

/// Offsets and bytes of each row's dictionary string; a null row is empty.
fn expand_byte_ids(
    ids: &[u32],
    nulls: &[u8],
    entries: Entries<'_>,
) -> Result<(Vec<u32>, Vec<u8>), String> {
    let entry = |id: u32| {
        entries
            .bytes(id as usize)
            .ok_or_else(|| format!("dictionary id {id} out of range"))
    };
    let present = || ids.iter().zip(nulls).filter(|(_, &present)| present != 0);
    let mut len = 0usize;
    for (&id, _) in present() {
        len += entry(id)?.len();
    }
    // The last offset is the largest: if it fits, every one does.
    u32::try_from(len).map_err(|_| "expanded strings exceed 4 GiB")?;
    let mut offsets = Vec::with_capacity(ids.len() + 1);
    let mut bytes = Vec::with_capacity(len);
    offsets.push(0);
    for (&id, &present) in ids.iter().zip(nulls) {
        if present != 0 {
            bytes.extend_from_slice(entry(id)?);
        }
        offsets.push(bytes.len() as u32);
    }
    Ok((offsets, bytes))
}

/// Each row's entry of `entries`, `N` little-endian bytes each that `read` reads; a null
/// row's is the default.
fn expand_ids<const N: usize, T: Default>(
    ids: &[u32],
    nulls: &[u8],
    entries: &[u8],
    read: impl Fn([u8; N]) -> T,
) -> Result<Vec<T>, String> {
    let entries = entries.as_chunks::<N>().0;
    // Not collected through `Result`, whose iterator has no length: the values' room is
    // reserved once.
    let mut values = Vec::with_capacity(ids.len());
    for (&id, &present) in ids.iter().zip(nulls) {
        if present == 0 {
            values.push(T::default());
            continue;
        }
        let entry = entries.get(id as usize).ok_or_else(|| {
            format!(
                "dictionary id {id} out of range ({} entries)",
                entries.len()
            )
        })?;
        values.push(read(*entry));
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DictEntries, Entry};
    use std::sync::Arc;

    /// Rows copied from a view, all of them or the selected ones, keep their width, and a
    /// numeric dictionary expands at its entries' width: an owned batch never widens.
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
}
