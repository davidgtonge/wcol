use super::values::{gather, FloatVec, IntVec};
use super::wcol_batch::{
    pack_utf8, text_end, utf8_span, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use crate::error::{WcolError, WcolResult};
use crate::mask::{for_each_set, SelectionMask};

mod column;

pub use column::{OwnedColumn, OwnedData};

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
    pub(crate) fn with_columns(columns: usize) -> Self {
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
    pub(crate) fn remap_dict_ids<E>(
        &mut self,
        mut remap: impl FnMut(u32, &mut [u32], &[u8], &mut DictionaryValues) -> Result<(), E>,
    ) -> Result<(), E> {
        for col in &mut self.columns {
            if let OwnedData::DictId { ids, dict } = &mut col.data {
                remap(col.column, ids, &col.nulls, dict)?;
            }
        }
        Ok(())
    }

    /// Each column, and a dictionary column's dictionary, numbered as `to` numbers it: a
    /// column it does not number is an error.
    pub fn renumber(&mut self, to: impl Fn(u32) -> Option<u32>) -> WcolResult<()> {
        for col in &mut self.columns {
            let column = col.column;
            col.column = to(column).ok_or_else(|| format!("no number for column {column}"))?;
            if let OwnedData::DictId { dict, .. } = &mut col.data {
                dict.column = col.column;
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
            if let OwnedData::DictId { dict, .. } = &mut col.data {
                dict.scope = scope;
            }
        }
    }

    pub fn push_i64_column(&mut self, column: u32, values: Vec<i64>, nulls: Vec<u8>) {
        self.columns.push(OwnedColumn {
            column,
            nulls,
            data: OwnedData::I64(IntVec::I64(values)),
        });
    }

    pub fn push_f64_column(&mut self, column: u32, values: Vec<f64>, nulls: Vec<u8>) {
        self.columns.push(OwnedColumn {
            column,
            nulls,
            data: OwnedData::F64(FloatVec::F64(values)),
        });
    }

    pub fn push_dict_id_column(
        &mut self,
        column: u32,
        ids: Vec<u32>,
        nulls: Vec<u8>,
        dict: DictionaryValues,
    ) {
        self.columns.push(OwnedColumn {
            column,
            nulls,
            data: OwnedData::DictId { ids, dict },
        });
    }

    pub fn push_utf8_column(
        &mut self,
        column: u32,
        offsets: Vec<u32>,
        bytes: Vec<u8>,
        nulls: Vec<u8>,
    ) {
        self.columns.push(OwnedColumn {
            column,
            nulls,
            data: OwnedData::Utf8 { offsets, bytes },
        });
    }

    /// Replace the dictionary columns `columns` with their plain values.
    pub fn expand_dicts(&mut self, columns: &[u32]) -> WcolResult<()> {
        for col in &mut self.columns {
            let OwnedData::DictId { ids, .. } = &col.data else {
                continue;
            };
            if columns.contains(&col.column) {
                let mut plain = col.empty_with(ids.len(), col.text_bytes().unwrap_or(0))?;
                plain.append(col)?;
                *col = plain;
            }
        }
        Ok(())
    }

    /// `other`'s columns after this batch's: the same rows, side by side, neither masked.
    /// `other` holds no dictionary ids, so its columns need none of this batch's scope.
    pub fn append_columns(&mut self, other: Self) -> WcolResult<()> {
        if other.row_count != self.row_count {
            return Err("appended columns of another row count".into());
        }
        if self.selection.is_some() || other.selection.is_some() {
            return Err("appended columns of a masked batch".into());
        }
        let dictionary = |col: &OwnedColumn| matches!(col.data, OwnedData::DictId { .. });
        if other.columns.iter().any(dictionary) {
            return Err("appended columns of dictionary ids".into());
        }
        self.columns.extend(other.columns);
        Ok(())
    }

    /// One more row, NULL in every column: a value of zero (an empty string, id 0), not
    /// present.
    pub fn push_null_row(&mut self) -> WcolResult<()> {
        if self.selection.is_some() {
            return Err("a NULL row pushed to a masked batch".into());
        }
        for col in &mut self.columns {
            match &mut col.data {
                OwnedData::I64(IntVec::I64(v)) => v.push(0),
                OwnedData::I64(IntVec::I32(v)) => v.push(0),
                OwnedData::I64(IntVec::Bools(v)) => v.push(0),
                OwnedData::F64(FloatVec::F64(v)) => v.push(0.0),
                OwnedData::F64(FloatVec::F32(v)) => v.push(0.0),
                OwnedData::DictId { ids, .. } => ids.push(0),
                OwnedData::Utf8 { offsets, .. } => {
                    let end = offsets.last().copied().unwrap_or(0);
                    offsets.push(end);
                }
            }
            col.nulls.push(0);
        }
        self.row_count += 1;
        Ok(())
    }

    /// Say its columns hold `rows` rows: an error unless each has a value and a presence for
    /// every one, and no more.
    pub fn set_row_count(&mut self, rows: usize) -> WcolResult<()> {
        for col in &self.columns {
            let aligned = match &col.data {
                OwnedData::I64(values) => values.view().len() == rows,
                OwnedData::F64(values) => values.view().len() == rows,
                OwnedData::DictId { ids, .. } => ids.len() == rows,
                // A leading 0, then each row's end.
                OwnedData::Utf8 { offsets, .. } => offsets.len().checked_sub(1) == Some(rows),
            };
            if !aligned || col.nulls.len() != rows {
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
    pub fn from_view(view: &WcolBatch<'_>, selected: Option<&[u32]>) -> WcolResult<Self> {
        let mut out = Self::empty();
        let Some(words) = selected else {
            out.dict_scope = view.dict_scope;
            out.columns.reserve_exact(view.columns.len());
            for col in view.columns {
                let data = match *col {
                    WcolColumn::I64 { values, .. } => OwnedData::I64(IntVec::copy(values)),
                    WcolColumn::F64 { values, .. } => OwnedData::F64(FloatVec::copy(values)),
                    WcolColumn::DictId {
                        ids, dictionary, ..
                    } => OwnedData::DictId {
                        ids: ids.to_vec(),
                        dict: dictionary.keep(),
                    },
                    WcolColumn::Utf8 {
                        offsets,
                        lengths,
                        bytes,
                        ..
                    } => {
                        let (offsets, bytes) = pack_utf8(offsets, lengths, bytes, view.row_count);
                        OwnedData::Utf8 { offsets, bytes }
                    }
                };
                out.columns.push(OwnedColumn {
                    column: col.column(),
                    nulls: col.nulls().to_vec(),
                    data,
                });
            }
            out.set_row_count(view.row_count)?;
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
    pub fn refill_from(&mut self, src: &WcolBatch<'_>, rows: &[usize]) -> WcolResult<()> {
        self.refill(src, rows, Ids::Kept)
    }

    /// This batch's rows become rows `rows` of `src` as [`Self::refill_from`] makes them, but
    /// each dictionary column's rows as its entries' values: the batch holds no dictionary,
    /// so it keeps none alive, and it may refill from one lent only for the step.
    pub fn refill_resolved(&mut self, src: &WcolBatch<'_>, rows: &[usize]) -> WcolResult<()> {
        self.refill(src, rows, Ids::Resolved)
    }

    fn refill(&mut self, src: &WcolBatch<'_>, rows: &[usize], ids: Ids) -> WcolResult<()> {
        if rows.iter().any(|&row| row >= src.row_count) {
            return Err("gather row out of range".into());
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
    pub fn concat(batches: &[&OwnedWcolBatch]) -> WcolResult<Self> {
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
    pub fn with_room(&self, rows: usize) -> WcolResult<Self> {
        let text = |at: usize| {
            let text = self.columns[at].text_bytes().unwrap_or(0);
            text.saturating_mul(rows as u64) / self.row_count.max(1) as u64
        };
        self.empty_with(rows, text)
    }

    fn empty_with(&self, rows: usize, text: impl Fn(usize) -> u64) -> WcolResult<Self> {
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
    pub fn append(&mut self, from: &Self) -> WcolResult<()> {
        if self.selection.is_some() || from.selection.is_some() {
            return Err("append of a masked batch".into());
        }
        if self.columns.len() != from.columns.len() {
            return Err("append of other columns".into());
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
    /// before the copy, so its room can be asked for first. Summed as a `u64`: rows may share
    /// a dictionary entry, so where `usize` is 32 bits their sum may pass it, and is then the
    /// most a `usize` holds, more than any room, not a sum that wrapped to less.
    pub fn text_bytes(view: &WcolBatch<'_>, selected: Option<&[u32]>) -> usize {
        let rows = view.row_count;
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
        let text: u64 = view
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
    fn gather(&mut self, view: &WcolBatch<'_>, rows: &[usize]) -> WcolResult<()> {
        let ids = self.columns.iter().map(|col| col.column);
        if !ids.eq(view.columns.iter().map(WcolColumn::column)) {
            return Err("gather of other columns".into());
        }
        for (dest, col) in self.columns.iter_mut().zip(view.columns) {
            match (&mut dest.data, *col) {
                (OwnedData::I64(values), WcolColumn::I64 { values: from, .. }) => {
                    values.gather(from, rows)
                }
                (OwnedData::F64(values), WcolColumn::F64 { values: from, .. }) => {
                    values.gather(from, rows)
                }
                (OwnedData::DictId { ids, .. }, WcolColumn::DictId { ids: from, .. }) => {
                    gather(ids, from, rows)
                }
                (
                    data,
                    WcolColumn::DictId {
                        ids,
                        nulls,
                        dictionary,
                        ..
                    },
                ) => gather_resolved(data, ids, nulls, dictionary.as_entries(), rows)?,
                (
                    OwnedData::Utf8 { offsets, bytes },
                    WcolColumn::Utf8 {
                        offsets: from,
                        lengths,
                        bytes: data,
                        ..
                    },
                ) => {
                    let span = |row| utf8_span(from, lengths, data, row);
                    let len: u64 = rows.iter().map(|&row| span(row).len() as u64).sum();
                    // The last offset is the largest: if it fits, every one does.
                    text_end(bytes.len() as u64 + len, "utf8 gather overflow")?;
                    // Exact: a refilled row's room is what its string needs, as a top-k counts
                    // it, not a doubling.
                    bytes.reserve_exact(len as usize);
                    offsets.reserve(rows.len());
                    for &row in rows {
                        bytes.extend_from_slice(span(row));
                        offsets.push(bytes.len() as u32);
                    }
                }
                _ => return Err("gather column type mismatch".into()),
            }
            gather(&mut dest.nulls, col.nulls(), rows);
        }
        // Not checked again by [`Self::set_row_count`]: every column took a value and a presence
        // for each of `rows`, and a top-k comes here for each row it keeps, of every column.
        self.row_count += rows.len();
        Ok(())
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

/// Append rows `rows` of a dictionary column, `ids` and `present`, to `dest`, a plain column's
/// values of its `entries`' kind and width, as theirs: a null row's is zero, or empty.
fn gather_resolved(
    dest: &mut OwnedData,
    ids: &[u32],
    present: &[u8],
    entries: Entries<'_>,
    rows: &[usize],
) -> WcolResult<()> {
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
        (OwnedData::I64(values), Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_)) => {
            for &row in rows {
                // Each entry fits the width its column was made at for these entries.
                match values {
                    IntVec::I64(v) => v.push(int(row)?),
                    IntVec::I32(v) => v.push(int(row)? as i32),
                    IntVec::Bools(v) => v.push(int(row)? as u8),
                }
            }
        }
        (OwnedData::F64(values), Entries::Float(_) | Entries::Double(_)) => {
            for &row in rows {
                match values {
                    FloatVec::F64(v) => v.push(float(row)?),
                    FloatVec::F32(v) => v.push(float(row)? as f32),
                }
            }
        }
        (OwnedData::Utf8 { offsets, bytes }, Entries::Bytes(..)) => {
            let span = |row: usize| match present[row] {
                0 => Ok(&[][..]),
                _ => entries.bytes(ids[row] as usize).ok_or_else(|| missing(row)),
            };
            let mut len = 0u64;
            for &row in rows {
                len += span(row)?.len() as u64;
            }
            text_end(bytes.len() as u64 + len, "utf8 gather overflow")?;
            bytes.reserve_exact(len as usize);
            offsets.reserve(rows.len());
            for &row in rows {
                bytes.extend_from_slice(span(row)?);
                offsets.push(bytes.len() as u32);
            }
        }
        _ => return Err("gather column type mismatch".into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
