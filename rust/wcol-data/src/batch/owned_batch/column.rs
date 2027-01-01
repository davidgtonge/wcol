//! A column of an owned batch: its values by their kind, and a dictionary's entries appended to
//! it as plain values.

use crate::batch::dictionary::{DictEntries, DictRef, Entries};
use crate::batch::values::{FloatVec, IntVec};
use crate::batch::wcol_batch::{holds_null, text_end, WcolColumn};
use crate::error::WcolResult;

/// A column of an [`OwnedWcolBatch`].
#[derive(Clone, Debug)]
pub struct OwnedColumn {
    /// The catalog column this is.
    pub column: u32,
    /// A row is NULL where it holds 0.
    pub present: Vec<u8>,
    pub data: OwnedData,
}

/// An [`OwnedColumn`]'s values, by their kind.
#[derive(Clone, Debug)]
pub enum OwnedData {
    I64(IntVec),
    F64(FloatVec),
    DictId { ids: Vec<u32>, dict: DictEntries },
    Utf8 { offsets: Vec<u32>, bytes: Vec<u8> },
}

impl OwnedData {
    /// No strings yet, with room for the offsets of `rows` and for `bytes` bytes.
    fn empty_utf8(rows: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self::Utf8 {
            offsets,
            bytes: Vec::with_capacity(bytes),
        }
    }

    /// Emptied, its room kept.
    fn clear(&mut self) {
        match self {
            Self::I64(values) => values.clear(),
            Self::F64(values) => values.clear(),
            Self::DictId { ids, .. } => ids.clear(),
            Self::Utf8 { offsets, bytes } => {
                offsets.clear();
                offsets.push(0);
                bytes.clear();
            }
        }
    }
}

impl OwnedColumn {
    fn new(column: u32, present: Vec<u8>, data: OwnedData) -> Self {
        Self {
            column,
            present,
            data,
        }
    }

    pub fn i64(column: u32, values: Vec<i64>, present: Vec<u8>) -> Self {
        Self::new(column, present, OwnedData::I64(IntVec::I64(values)))
    }

    pub fn f64(column: u32, values: Vec<f64>, present: Vec<u8>) -> Self {
        Self::new(column, present, OwnedData::F64(FloatVec::F64(values)))
    }

    /// Row `r`, where present, is entry `ids[r]` of `dict`.
    pub fn dict_id(column: u32, ids: Vec<u32>, present: Vec<u8>, dict: DictEntries) -> Self {
        Self::new(column, present, OwnedData::DictId { ids, dict })
    }

    /// Row `r` is `bytes[offsets[r]..offsets[r + 1]]`: the first offset is 0 and the last the
    /// bytes' length, or no batch takes it.
    pub fn utf8(column: u32, offsets: Vec<u32>, bytes: Vec<u8>, present: Vec<u8>) -> Self {
        Self::new(column, present, OwnedData::Utf8 { offsets, bytes })
    }

    /// Its rows, if it has a value and a presence for each, and a text's are all of its bytes, as
    /// [`Self::append`] takes them to be.
    pub(super) fn rows(&self) -> Option<usize> {
        if let OwnedData::Utf8 { offsets, bytes } = &self.data {
            let ends = (offsets.first()?, *offsets.last()? as usize);
            if ends != (&0, bytes.len()) {
                return None;
            }
        }
        self.view().rows()
    }

    /// A view of it, its slices borrowed.
    pub(super) fn view(&self) -> WcolColumn<'_> {
        let (column, present) = (self.column, self.present.as_slice());
        match &self.data {
            OwnedData::I64(values) => WcolColumn::I64 {
                column,
                values: values.view(),
                present,
            },
            OwnedData::F64(values) => WcolColumn::F64 {
                column,
                values: values.view(),
                present,
            },
            OwnedData::DictId { ids, dict } => WcolColumn::DictId {
                column,
                ids,
                present,
                dictionary: DictRef::Shared(dict),
            },
            OwnedData::Utf8 { offsets, bytes } => WcolColumn::Utf8 {
                column,
                offsets,
                lengths: None,
                bytes,
                present,
            },
        }
    }

    /// No rows yet of `col`'s column, kind and width, with its dictionary; room for the offsets
    /// of `rows` strings.
    pub(super) fn empty_like(col: &WcolColumn<'_>, rows: usize) -> Self {
        let data = match *col {
            WcolColumn::I64 { values, .. } => OwnedData::I64(IntVec::empty_like(values)),
            WcolColumn::F64 { values, .. } => OwnedData::F64(FloatVec::empty_like(values)),
            WcolColumn::DictId { dictionary, .. } => OwnedData::DictId {
                ids: Vec::new(),
                dict: dictionary.keep(),
            },
            WcolColumn::Utf8 { .. } => OwnedData::empty_utf8(rows, 0),
        };
        Self {
            column: col.column(),
            present: Vec::new(),
            data,
        }
    }

    /// No rows yet of `col`'s column as [`Self::empty_like`] makes it, but a dictionary column
    /// as its entries' plain values, at their width: it holds no dictionary.
    pub(super) fn empty_resolved(col: &WcolColumn<'_>, rows: usize) -> Self {
        let WcolColumn::DictId {
            column, dictionary, ..
        } = *col
        else {
            return Self::empty_like(col, rows);
        };
        let data = match dictionary.as_entries() {
            Entries::Bools(_) => OwnedData::I64(IntVec::Bools(Vec::new())),
            Entries::Int32(_) => OwnedData::I64(IntVec::I32(Vec::new())),
            Entries::Int64(_) => OwnedData::I64(IntVec::I64(Vec::new())),
            Entries::Float(_) => OwnedData::F64(FloatVec::F32(Vec::new())),
            Entries::Double(_) => OwnedData::F64(FloatVec::F64(Vec::new())),
            Entries::Bytes(..) => OwnedData::empty_utf8(rows, 0),
        };
        Self {
            column,
            present: Vec::new(),
            data,
        }
    }

    /// Emptied for `col`'s rows as [`Self::empty_resolved`] holds them, its room kept, if it
    /// already holds them so; false if not. Compares layouts without making a column.
    pub(super) fn clear_resolved(&mut self, col: &WcolColumn<'_>) -> bool {
        let WcolColumn::DictId {
            column, dictionary, ..
        } = *col
        else {
            return self.clear_for(col);
        };
        let same = matches!(
            (&self.data, dictionary.as_entries()),
            (OwnedData::I64(IntVec::Bools(_)), Entries::Bools(_))
                | (OwnedData::I64(IntVec::I32(_)), Entries::Int32(_))
                | (OwnedData::I64(IntVec::I64(_)), Entries::Int64(_))
                | (OwnedData::F64(FloatVec::F32(_)), Entries::Float(_))
                | (OwnedData::F64(FloatVec::F64(_)), Entries::Double(_))
                | (OwnedData::Utf8 { .. }, Entries::Bytes(..))
        );
        if !same || self.column != column {
            return false;
        }
        self.present.clear();
        self.data.clear();
        true
    }

    /// No rows yet of its column, kind and width, a dictionary's as [`Self::empty_resolved`]
    /// has them, with room for `rows` rows and, a string column, `strings` bytes.
    pub(super) fn empty_with(&self, rows: usize, strings: u64) -> WcolResult<Self> {
        let data = match &self.data {
            OwnedData::I64(values) => OwnedData::I64(values.with_capacity(rows)),
            OwnedData::F64(values) => OwnedData::F64(values.with_capacity(rows)),
            OwnedData::Utf8 { .. } => {
                // Its last offset is its largest: if that fits, every one does.
                text_end(strings, "a batch of text past 4 GiB")?;
                OwnedData::empty_utf8(rows, strings as usize)
            }
            OwnedData::DictId { .. } => {
                return Self::empty_resolved(&self.view(), 0).empty_with(rows, strings)
            }
        };
        Ok(Self {
            column: self.column,
            present: Vec::with_capacity(rows),
            data,
        })
    }

    /// Bytes its buffers take on the heap, and its dictionary's entries, whoever else shares
    /// them, if `new` says they are not counted yet.
    pub(super) fn heap_bytes(&self, mut new: impl FnMut(&DictEntries) -> bool) -> usize {
        let data = match &self.data {
            OwnedData::I64(values) => values.heap_bytes(),
            OwnedData::F64(values) => values.heap_bytes(),
            OwnedData::DictId { ids, dict } => {
                let entries = match new(dict) {
                    true => dict.byte_len() + DICTIONARY_BYTES,
                    false => 0,
                };
                ids.capacity() * size_of::<u32>() + entries
            }
            OwnedData::Utf8 { offsets, bytes } => {
                offsets.capacity() * size_of::<u32>() + bytes.capacity()
            }
        };
        self.present.capacity() + data
    }

    /// The most a plain copy of its first `rows` rows takes, as a sort or a join makes one:
    /// eight bytes a value and one a null; a string's offset and its bytes, a dictionary
    /// string's entry included. The most a `usize` holds if that is more.
    pub(super) fn plain_bytes(&self, rows: usize) -> usize {
        match self.text_bytes() {
            None => rows * (size_of::<i64>() + 1),
            Some(text) => usize::try_from(text)
                .unwrap_or(usize::MAX)
                .saturating_add(rows * (size_of::<u32>() + 1) + size_of::<u32>()),
        }
    }

    /// The bytes of its rows' strings, a dictionary's as often as its rows have them; `None` if
    /// it holds numbers. A `u64`: rows may share an entry, so where `usize` is 32 bits their
    /// sum may pass it before it is refused ([`text_end`]).
    pub(super) fn text_bytes(&self) -> Option<u64> {
        match &self.data {
            OwnedData::I64(_) | OwnedData::F64(_) => None,
            OwnedData::Utf8 { bytes, .. } => Some(bytes.len() as u64),
            OwnedData::DictId { ids, dict } => {
                let entries = dict.as_entries();
                let Entries::Bytes(..) = entries else {
                    return None;
                };
                let present = ids
                    .iter()
                    .zip(&self.present)
                    .filter(|(_, &present)| present != 0);
                let text = present.filter_map(|(&id, _)| entries.bytes(id as usize));
                Some(text.map(|text| text.len() as u64).sum())
            }
        }
    }

    /// Append `from`'s rows, whole, a dictionary's as its entries' values: a null row's is zero,
    /// or empty. Numbers of two widths are held at 64 bits.
    pub(super) fn append(&mut self, from: &Self) -> WcolResult<()> {
        if self.column != from.column {
            return Err("append of another column".into());
        }
        let present = &from.present;
        match (&mut self.data, &from.data) {
            (OwnedData::I64(values), OwnedData::I64(from)) => values.append(from.view()),
            (OwnedData::F64(values), OwnedData::F64(from)) => values.append(from.view()),
            (OwnedData::I64(values), OwnedData::DictId { ids, dict }) => {
                append_ints(values, ids, present, dict.as_entries())?
            }
            (OwnedData::F64(values), OwnedData::DictId { ids, dict }) => {
                append_floats(values, ids, present, dict.as_entries())?
            }
            (
                OwnedData::Utf8 { offsets, bytes },
                OwnedData::Utf8 {
                    offsets: from,
                    bytes: text,
                },
            ) => {
                let base = bytes.len();
                text_end(base + text.len(), "a batch of text past 4 GiB")?;
                offsets.extend(from.iter().skip(1).map(|end| base as u32 + end));
                bytes.extend_from_slice(text);
            }
            (OwnedData::Utf8 { offsets, bytes }, OwnedData::DictId { ids, dict }) => {
                append_strings(offsets, bytes, ids, present, dict.as_entries())?
            }
            _ => return Err("append of a column of another kind".into()),
        }
        self.present.extend_from_slice(present);
        Ok(())
    }

    /// Give back the room its rows do not fill.
    pub(super) fn shrink(&mut self) {
        self.present.shrink_to_fit();
        match &mut self.data {
            OwnedData::I64(values) => values.shrink(),
            OwnedData::F64(values) => values.shrink(),
            OwnedData::DictId { ids, .. } => ids.shrink_to_fit(),
            OwnedData::Utf8 { offsets, bytes } => {
                offsets.shrink_to_fit();
                bytes.shrink_to_fit();
            }
        }
    }

    /// Emptied for `col`'s rows, its room kept, if it holds `col`'s column at its kind and
    /// width; false if not. A dictionary column takes `col`'s dictionary, which the ids it
    /// gains index.
    pub(super) fn clear_for(&mut self, col: &WcolColumn<'_>) -> bool {
        if self.column != col.column() {
            return false;
        }
        self.present.clear();
        match (&mut self.data, *col) {
            (OwnedData::I64(values), WcolColumn::I64 { values: from, .. }) => {
                values.clear_for(from)
            }
            (OwnedData::F64(values), WcolColumn::F64 { values: from, .. }) => {
                values.clear_for(from)
            }
            (OwnedData::DictId { ids, dict }, WcolColumn::DictId { dictionary, .. }) => {
                ids.clear();
                *dict = dictionary.keep();
                true
            }
            (data @ OwnedData::Utf8 { .. }, WcolColumn::Utf8 { .. }) => {
                data.clear();
                true
            }
            _ => false,
        }
    }
}

/// What a dictionary holds on the heap besides its entries: its shared vectors' headers.
const DICTIONARY_BYTES: usize = 128;

/// Append each row's entry of a dictionary of integers.
fn append_ints(
    to: &mut IntVec,
    ids: &[u32],
    present: &[u8],
    entries: Entries<'_>,
) -> WcolResult<()> {
    match (&mut *to, entries) {
        (IntVec::Bools(to), Entries::Bools(e)) => append_ids(to, ids, present, e, |[b]| b),
        (IntVec::I32(to), Entries::Int32(e)) => append_ids(to, ids, present, e, i32::from_le_bytes),
        (IntVec::I64(to), Entries::Int64(e)) => append_ids(to, ids, present, e, i64::from_le_bytes),
        (IntVec::I64(to), Entries::Int32(e)) => {
            append_ids(to, ids, present, e, |b| i32::from_le_bytes(b).into())
        }
        (IntVec::I64(to), Entries::Bools(e)) => append_ids(to, ids, present, e, |[b]| b.into()),
        (_, Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_)) => {
            to.widen();
            append_ints(to, ids, present, entries)
        }
        _ => Err("append of a column of another kind".into()),
    }
}

/// Append each row's entry of a dictionary of floats.
fn append_floats(
    to: &mut FloatVec,
    ids: &[u32],
    present: &[u8],
    entries: Entries<'_>,
) -> WcolResult<()> {
    match (&mut *to, entries) {
        (FloatVec::F32(to), Entries::Float(e)) => {
            append_ids(to, ids, present, e, f32::from_le_bytes)
        }
        (FloatVec::F64(to), Entries::Double(e)) => {
            append_ids(to, ids, present, e, f64::from_le_bytes)
        }
        (FloatVec::F64(to), Entries::Float(e)) => {
            append_ids(to, ids, present, e, |b| f32::from_le_bytes(b).into())
        }
        (FloatVec::F32(_), Entries::Double(_)) => {
            to.widen();
            append_floats(to, ids, present, entries)
        }
        _ => Err("append of a column of another kind".into()),
    }
}

/// Append each row's string of a dictionary, and its end; a null row's is empty.
fn append_strings(
    offsets: &mut Vec<u32>,
    bytes: &mut Vec<u8>,
    ids: &[u32],
    present: &[u8],
    entries: Entries<'_>,
) -> WcolResult<()> {
    let Entries::Bytes(..) = entries else {
        return Err("append of a column of another kind".into());
    };
    offsets.reserve(ids.len());
    for (&id, &present) in ids.iter().zip(present) {
        if present != 0 {
            let entry = entries.bytes(id as usize);
            bytes.extend_from_slice(
                entry.ok_or_else(|| format!("dictionary id {id} out of range"))?,
            );
        }
        offsets.push(bytes.len() as u32);
    }
    // The last offset is the largest: if it fits, every one does.
    text_end(bytes.len(), "a batch of text past 4 GiB")?;
    Ok(())
}

/// Append each row's entry of `entries`, `N` little-endian bytes each that `read` reads; a
/// null row's is the default.
fn append_ids<const N: usize, T: Default>(
    to: &mut Vec<T>,
    ids: &[u32],
    present: &[u8],
    entries: &[u8],
    read: impl Fn([u8; N]) -> T,
) -> WcolResult<()> {
    let entries = entries.as_chunks::<N>().0;
    // Most batches have no NULL and every id in range, which one look at the whole batch tells:
    // then no row is checked by itself.
    let greatest = ids.iter().fold(0, |greatest, &id| id.max(greatest));
    if (greatest as usize) < entries.len() && present.len() == ids.len() && !holds_null(present) {
        to.extend(ids.iter().map(|&id| read(entries[id as usize])));
        return Ok(());
    }
    to.reserve(ids.len());
    for (&id, &present) in ids.iter().zip(present) {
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
