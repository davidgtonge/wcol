//! A small table whose rows a scan finds by a key of its own rows: what a join to a table of one
//! row a key gives, without sending a row anywhere. A step of the job reads it once, and every scan
//! shares it.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, Entry, OwnedWcolBatch, RowBatchWcsIngress, WcolColumn};
use wcol_predicate::Bits;

use super::native::NativeHost;

/// Rows by an integer key that no two of them share. They lie in the order of their keys, so that a
/// row's place is how many keys come before its own: the bits before its key's.
pub struct Lookup {
    keys: Bits,
    /// The keys before each word of `keys`.
    before: Vec<u32>,
    columns: Vec<Found>,
}

/// A [`Lookup`] as every scan of a native host's job shares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shared(Arc<Lookup>, NativeHost);

impl Shared {
    /// `None` in a Wasm build, whose programs hold none.
    pub fn new(rows: Lookup) -> Option<Self> {
        NativeHost::HERE.map(|host| Self(Arc::new(rows), host))
    }
}

impl Deref for Shared {
    type Target = Lookup;

    fn deref(&self) -> &Lookup {
        &self.0
    }
}

/// A column of a [`Lookup`], by place.
pub struct Found {
    pub values: FoundValues,
    /// 1 for each value and 0 for each NULL, where there is one.
    pub present: Option<Vec<u8>>,
    /// The least and the greatest of its integers.
    range: Option<(i64, i64)>,
    /// Its entry in the catalog of the step that read it.
    pub typed: CatalogColumn,
}

pub enum FoundValues {
    Ints(Vec<i64>),
    Floats(Vec<f64>),
    /// Of few texts, each row's place among them.
    Words {
        ids: Vec<u32>,
        words: DictEntries,
    },
    /// Of many, where in `bytes` each row's starts, and its length, `longest` at most.
    Texts {
        starts: Vec<u32>,
        lengths: Vec<u32>,
        longest: u32,
        bytes: Vec<u8>,
    },
}

/// What a [`Lookup`] is made of: the columns of a step's rows, and the most bytes it may take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LookupOf {
    pub key: u32,
    /// Each with its entry in the step's catalog, which the looked-up column keeps.
    pub columns: Vec<(u32, CatalogColumn)>,
    pub room: usize,
    /// The most rows the step gives: with more it was cut short.
    pub most_rows: usize,
}

/// The most texts a column holds as [`FoundValues::Words`]: each scan computes what it does of a
/// text once for each of them.
const MOST_WORDS: usize = 1 << 10;

/// Two are one only if they are the same one: a scan's columns of a lookup name it, and are
/// compared as they are planned.
impl PartialEq for Lookup {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for Lookup {}

impl fmt::Debug for Lookup {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (rows, columns) = (self.rows(), self.columns.len());
        write!(out, "Lookup({rows} rows of {columns} columns)")
    }
}

impl Lookup {
    /// The rows in row frames `rows`, as [`Self::of`] makes one.
    pub fn read(rows: &[u8], of: &LookupOf) -> WcolResult<Option<Self>> {
        let mut ingress = RowBatchWcsIngress::new();
        ingress.feed(rows)?;
        ingress.finish_feed()?;
        Self::of(&ingress.take_batches(), of)
    }

    /// The rows of `batches` by their integer key, each with its columns: `None` where two have one
    /// key or a row has none, or where there is no room for them.
    pub fn of(batches: &[OwnedWcolBatch], of: &LookupOf) -> WcolResult<Option<Self>> {
        let &LookupOf {
            key,
            ref columns,
            room,
            most_rows,
        } = of;
        let rows = batches.iter().map(OwnedWcolBatch::row_count).sum();
        if rows > most_rows {
            return Ok(None);
        }
        let mut found = Vec::with_capacity(rows);
        for batch in batches {
            let mut storage = Vec::new();
            let view = batch.view_with(&mut storage);
            let column = column_of(view.columns, key)?;
            column.each_int(view.row_count, None, |_, key| found.extend(key))?;
        }
        if found.len() < rows {
            return Ok(None);
        }
        let keys = match found.is_empty() {
            true => Some(Bits::none()),
            false => Bits::of(found.iter().copied(), room),
        };
        let Some(keys) = keys.filter(|keys| keys.count() == found.len()) else {
            return Ok(None);
        };
        let mut lookup = Self::keyed(keys);
        let places: Vec<_> = found.iter().filter_map(|&key| lookup.place(key)).collect();
        drop(found);
        lookup.columns = (columns.iter())
            .map(|(column, typed)| Found::of(batches, *column, typed, &places))
            .collect::<WcolResult<_>>()?;
        Ok(Some(lookup).filter(|lookup| lookup.bytes() <= room))
    }

    /// A lookup of `keys`, with no column yet.
    fn keyed(keys: Bits) -> Self {
        let mut count = 0;
        let before = keys.words.iter().map(|word| {
            let before = count;
            count += word.count_ones();
            before
        });
        Self {
            before: before.collect(),
            keys,
            columns: Vec::new(),
        }
    }

    pub fn keys(&self) -> &Bits {
        &self.keys
    }

    pub fn rows(&self) -> usize {
        self.keys.count()
    }

    pub fn column(&self, at: u32) -> Option<&Found> {
        self.columns.get(at as usize)
    }

    /// The place of the row whose key is `key`, if there is one.
    #[inline(always)]
    pub fn place(&self, key: i64) -> Option<u32> {
        let bit = key.wrapping_sub(self.keys.least) as u64;
        let at = usize::try_from(bit / 64).ok()?;
        let (word, before) = (*self.keys.words.get(at)?, *self.before.get(at)?);
        let own = 1u64 << (bit % 64);
        (word & own != 0).then(|| before + (word & (own - 1)).count_ones())
    }

    /// What it holds.
    pub fn bytes(&self) -> usize {
        let columns = self.columns.iter().map(Found::bytes);
        self.keys.bytes() + size_of_val(&self.before[..]) + columns.sum::<usize>()
    }
}

/// `f` of each row of `column` of `batches`, by its place among `places`, and its value: `None` of a
/// NULL.
fn each_row(
    batches: &[OwnedWcolBatch],
    column: u32,
    places: &[u32],
    mut f: impl FnMut(usize, Option<Entry<'_>>) -> WcolResult<()>,
) -> WcolResult<()> {
    let mut places = places.iter();
    for batch in batches {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let values = column_of(view.columns, column)?;
        for (row, &place) in (0..view.row_count).zip(&mut places) {
            f(place as usize, values.entry(row)?)?;
        }
    }
    Ok(())
}

fn column_of<'b, 'a>(columns: &'b [WcolColumn<'a>], id: u32) -> WcolResult<&'b WcolColumn<'a>> {
    let found = columns.iter().find(|column| column.column() == id);
    found.ok_or_else(|| format!("a lookup's rows lack column {id}").into())
}

/// A lookup's values of more than one kind.
const MIXED: &str = "a lookup's column of two kinds of value";

impl Found {
    /// Column `column` of `batches`, `typed` so, whose rows go to `places`.
    fn of(
        batches: &[OwnedWcolBatch],
        column: u32,
        typed: &CatalogColumn,
        places: &[u32],
    ) -> WcolResult<Self> {
        let rows = places.len();
        let (mut present, mut range) = (vec![1; rows], None);
        let values = match typed.kind() {
            ColumnKind::Number if !typed.physical.is_float() => {
                let mut values = vec![0; rows];
                let mut left = places;
                for batch in batches {
                    let mut storage = Vec::new();
                    let view = batch.view_with(&mut storage);
                    let (places, rest) = left.split_at(view.row_count);
                    let column = column_of(view.columns, column)?;
                    column.each_int(view.row_count, None, |row, value| {
                        let place = places[row] as usize;
                        let Some(value) = value else {
                            present[place] = 0;
                            return;
                        };
                        values[place] = value;
                        let (least, most) = range.unwrap_or((value, value));
                        range = Some((least.min(value), most.max(value)));
                    })?;
                    left = rest;
                }
                FoundValues::Ints(values)
            }
            ColumnKind::Number => {
                let mut values = vec![0.0; rows];
                each_row(batches, column, places, |place, value| {
                    match value {
                        None => present[place] = 0,
                        Some(Entry::Float(value)) => values[place] = value,
                        Some(_) => return Err(MIXED.into()),
                    }
                    Ok(())
                })?;
                FoundValues::Floats(values)
            }
            ColumnKind::Text => match words(batches, column, places, &mut present)? {
                Some(words) => words,
                None => texts(batches, column, places, &mut present)?,
            },
        };
        let all = present.iter().all(|&one| one == 1);
        Ok(Self {
            values,
            present: (!all).then_some(present),
            range,
            typed: typed.clone(),
        })
    }

    pub fn range(&self) -> Option<(i64, i64)> {
        self.range
    }

    fn bytes(&self) -> usize {
        let values = match &self.values {
            FoundValues::Ints(values) => size_of_val(&values[..]),
            FoundValues::Floats(values) => size_of_val(&values[..]),
            FoundValues::Words { ids, words } => size_of_val(&ids[..]) + words.byte_len(),
            FoundValues::Texts {
                starts,
                lengths,
                bytes,
                ..
            } => size_of_val(&starts[..]) + size_of_val(&lengths[..]) + bytes.len(),
        };
        values + self.present.as_ref().map_or(0, Vec::len)
    }
}

/// The texts of column `column` of `batches` as [`FoundValues::Words`], and which rows have one in
/// `present`: `None` where they are more than [`MOST_WORDS`].
fn words(
    batches: &[OwnedWcolBatch],
    column: u32,
    places: &[u32],
    present: &mut [u8],
) -> WcolResult<Option<FoundValues>> {
    let mut known: FxHashMap<Vec<u8>, u32> = FxHashMap::default();
    let mut id_of = |text: &[u8]| {
        known.get(text).copied().or_else(|| {
            let id = known.len() as u32;
            (known.len() < MOST_WORDS).then(|| {
                known.insert(text.to_vec(), id);
                id
            })
        })
    };
    let mut ids = vec![0; places.len()];
    let mut places = places.iter().map(|&place| place as usize);
    for batch in batches {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let values = column_of(view.columns, column)?;
        // A dictionary's entry is looked for once, not once a row.
        let (entries, entry_of) = match values {
            WcolColumn::DictId {
                ids, dictionary, ..
            } => (dictionary.entry_count(), Some(*ids)),
            _ => (0, None),
        };
        let mut found: Vec<Option<u32>> = vec![None; entries];
        for (row, place) in (0..view.row_count).zip(&mut places) {
            let Some(text) = values.entry(row)? else {
                present[place] = 0;
                continue;
            };
            let Entry::Bytes(text) = text else {
                return Err(MIXED.into());
            };
            let entry = entry_of.map(|ids| ids[row] as usize);
            let id = entry.and_then(|entry| found[entry]).or_else(|| id_of(text));
            let Some(id) = id else {
                return Ok(None);
            };
            ids[place] = id;
            if let Some(entry) = entry {
                found[entry] = Some(id);
            }
        }
    }
    let mut words: Vec<_> = known.into_iter().collect();
    words.sort_unstable_by_key(|(_, id)| *id);
    let words: Vec<_> = words.into_iter().map(|(text, _)| text).collect();
    Ok(Some(FoundValues::Words {
        ids,
        words: DictEntries::byte_arrays(&words),
    }))
}

/// The texts of column `column` of `batches` as [`FoundValues::Texts`], and which rows have one in
/// `present`.
fn texts(
    batches: &[OwnedWcolBatch],
    column: u32,
    places: &[u32],
    present: &mut [u8],
) -> WcolResult<FoundValues> {
    let (mut starts, mut lengths) = (vec![0; places.len()], vec![0; places.len()]);
    let mut bytes = Vec::new();
    present.fill(1);
    each_row(batches, column, places, |place, text| {
        match text {
            None => present[place] = 0,
            Some(Entry::Bytes(text)) => {
                let end = u32::try_from(bytes.len() + text.len());
                end.map_err(|_| {
                    WcolError::new(ErrorClass::Refused, "a lookup's texts past 4 GiB")
                })?;
                (starts[place], lengths[place]) = (bytes.len() as u32, text.len() as u32);
                bytes.extend_from_slice(text);
            }
            Some(_) => return Err(MIXED.into()),
        }
        Ok(())
    })?;
    Ok(FoundValues::Texts {
        longest: lengths.iter().copied().max().unwrap_or(0),
        starts,
        lengths,
        bytes,
    })
}

#[cfg(test)]
mod tests;
