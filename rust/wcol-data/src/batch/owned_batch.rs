use super::values::{gather, FloatVec, IntVec};
use super::wcol_batch::{
    pack_utf8, utf8_span, DictRef, DictionaryValues, Entries, EntryKind, WcolBatch, WcolColumn,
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

    /// This batch with its large integer and float dictionary columns as plain values, or
    /// `None` when it has none. A hash exchange sends each partition a small share of the
    /// rows but the whole row-group dictionary, which the receiver keeps per producer. A
    /// dictionary with more entries than the batch has rows costs more than its values
    /// (eg. near-unique `WatchID`); a small one (eg. `RegionID`) stays cheaper as ids.
    /// Byte dictionaries stay: their entries can be much wider than an id.
    pub fn with_numeric_dicts_expanded(&self) -> Result<Option<Self>, String> {
        let rows = self.row_count;
        let numeric: Vec<u32> = self
            .columns
            .iter()
            .filter_map(|col| match col {
                OwnedColumn::DictId { column, dict, .. }
                    if dict.as_entries().kind() != EntryKind::Bytes
                        && dict.entry_count() > rows =>
                {
                    Some(*column)
                }
                _ => None,
            })
            .collect();
        if numeric.is_empty() {
            return Ok(None);
        }
        let mut out = self.clone();
        out.expand_dicts(&numeric)?;
        Ok(Some(out))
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
        out.init_columns_like(view, rows.len());
        out.gather(view, &rows)?;
        Ok(out)
    }

    /// Append rows `rows` of `src`, whatever it selects; the caller chose them.
    pub fn append_rows_from(&mut self, src: &WcolBatch<'_>, rows: &[usize]) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        if rows.iter().any(|&row| row >= src.row_count) {
            return Err("gather row out of range".to_string());
        }
        if self.columns.is_empty() && self.row_count == 0 {
            self.init_columns_like(src, rows.len());
        }
        self.gather(src, rows)
    }

    /// Empty columns of `template`'s kinds, ids and dictionaries, for an empty batch about to
    /// gain `rows` rows.
    fn init_columns_like(&mut self, template: &WcolBatch<'_>, rows: usize) {
        debug_assert!(self.columns.is_empty());
        self.dict_scope = template.dict_scope;
        self.columns.reserve_exact(template.columns.len());
        for col in template.columns {
            match *col {
                WcolColumn::I64 { column, values, .. } => self.columns.push(OwnedColumn::I64 {
                    column,
                    values: IntVec::empty_like(values),
                    nulls: Vec::new(),
                }),
                WcolColumn::F64 { column, values, .. } => self.columns.push(OwnedColumn::F64 {
                    column,
                    values: FloatVec::empty_like(values),
                    nulls: Vec::new(),
                }),
                WcolColumn::DictId {
                    column, dictionary, ..
                } => {
                    self.push_dict_id_column(column, Vec::new(), Vec::new(), dictionary.keep());
                }
                WcolColumn::Utf8 { column, .. } => {
                    let mut offsets = Vec::with_capacity(rows + 1);
                    offsets.push(0);
                    self.push_utf8_column(column, offsets, Vec::new(), Vec::new());
                }
            }
        }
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
    use crate::DictEntries;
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
}
