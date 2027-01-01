//! Rows of a small table that a scan's rows find by a key ([`Lookup`]): each one's place, and the
//! columns found there.

use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_data::mask::for_each_set;
use wcol_data::{DictRef, FloatValues, IntValues, WcolColumn};

use crate::program::lookup::{Found, FoundValues, Lookup};

/// `f` of each of `rows` rows that `selected` keeps, all without.
fn each(rows: usize, selected: Option<&[u32]>, mut f: impl FnMut(usize)) {
    match selected {
        Some(kept) => for_each_set(kept, |row| {
            if row < rows {
                f(row)
            }
        }),
        None => (0..rows).for_each(f),
    }
}

/// The place in a lookup of each row of the last batch that has one.
pub(super) struct Places {
    of: Arc<Lookup>,
    pub(super) values: Vec<i64>,
}

impl Places {
    pub(super) fn new(of: &Arc<Lookup>, batch_rows: usize) -> Self {
        Self {
            of: of.clone(),
            values: vec![0; batch_rows],
        }
    }

    /// The place of each of `rows` rows that `selected` keeps (all without), by its key in `input`:
    /// NULL where there is none, or the row is not selected.
    pub(super) fn compute(
        &mut self,
        id: u32,
        input: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let (valued, present) = (input.present(), &mut present[..rows]);
        present.fill(0);
        let values = &mut self.values[..rows];
        let of = &*self.of;
        let mut find = |row: usize, key: i64| {
            if let Some(place) = of.place(key).filter(|_| valued[row] != 0) {
                (values[row], present[row]) = (place.into(), 1);
            }
        };
        match input {
            WcolColumn::I64 { values: keys, .. } => match keys {
                IntValues::I64(keys) => each(rows, selected, |row| find(row, keys[row])),
                IntValues::I32(keys) => each(rows, selected, |row| find(row, keys[row].into())),
                IntValues::Bools(keys) => each(rows, selected, |row| find(row, keys[row].into())),
            },
            WcolColumn::DictId {
                ids, dictionary, ..
            } => {
                let entries = dictionary.as_entries();
                // A NULL row's id may be any.
                each(rows, selected, |row| {
                    if let Some(key) = entries.int(ids[row] as usize) {
                        find(row, key);
                    }
                })
            }
            WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. } => {
                return Err(
                    format!("computed column {id} looks up a key that is no integer").into(),
                )
            }
        }
        Ok(())
    }
}

/// A column found at the places another holds.
pub(super) struct FoundColumn {
    of: Arc<Lookup>,
    column: u32,
    held: Held,
}

/// What the last batch's rows found.
enum Held {
    Ints(Vec<i64>),
    Floats(Vec<f64>),
    /// Their places among the lookup's words.
    Words(Vec<u32>),
    /// Where each one's text is in the lookup's bytes, and its length.
    Texts(Vec<u32>, Vec<u32>),
}

impl FoundColumn {
    /// Column `column` of `of`: `None` where there is none.
    pub(super) fn new(of: &Arc<Lookup>, column: u32, batch_rows: usize) -> Option<Self> {
        let held = match of.column(column)?.values {
            FoundValues::Ints(_) => Held::Ints(vec![0; batch_rows]),
            FoundValues::Floats(_) => Held::Floats(vec![0.0; batch_rows]),
            FoundValues::Words { .. } => Held::Words(vec![0; batch_rows]),
            FoundValues::Texts { .. } => Held::Texts(vec![0; batch_rows], vec![0; batch_rows]),
        };
        Some(Self {
            of: of.clone(),
            column,
            held,
        })
    }

    /// What each of `rows` rows that `selected` keeps (all without) finds at its place in `places`.
    pub(super) fn compute(
        &mut self,
        id: u32,
        places: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let WcolColumn::I64 {
            values: IntValues::I64(places),
            present: placed,
            ..
        } = places
        else {
            return Err(format!("computed column {id} is found at no place").into());
        };
        let Some(Found {
            values,
            present: valued,
            ..
        }) = self.of.column(self.column)
        else {
            return Err(format!("computed column {id} is not in its lookup").into());
        };
        let present = &mut present[..rows];
        present.copy_from_slice(&placed[..rows]);
        let kept = |row: usize| (placed[row] != 0).then(|| places[row] as usize);
        match (values, &mut self.held) {
            (FoundValues::Ints(values), Held::Ints(out)) => each(rows, selected, |row| {
                if let Some(place) = kept(row) {
                    out[row] = values[place];
                }
            }),
            (FoundValues::Floats(values), Held::Floats(out)) => each(rows, selected, |row| {
                if let Some(place) = kept(row) {
                    out[row] = values[place];
                }
            }),
            (FoundValues::Words { ids, .. }, Held::Words(out)) => each(rows, selected, |row| {
                if let Some(place) = kept(row) {
                    out[row] = ids[place];
                }
            }),
            (
                FoundValues::Texts {
                    starts, lengths, ..
                },
                Held::Texts(own_starts, own_lengths),
            ) => each(rows, selected, |row| {
                if let Some(place) = kept(row) {
                    (own_starts[row], own_lengths[row]) = (starts[place], lengths[place]);
                }
            }),
            _ => return Err(format!("computed column {id} changed its kind").into()),
        }
        if let Some(valued) = valued {
            each(rows, selected, |row| {
                if let Some(place) = kept(row) {
                    present[row] = valued[place];
                }
            });
        }
        Ok(())
    }

    /// The last batch's rows, as column `id`.
    pub(super) fn view<'a>(
        &'a self,
        id: u32,
        rows: usize,
        present: &'a [u8],
    ) -> WcolResult<WcolColumn<'a>> {
        let found = self.of.column(self.column).map(|found| &found.values);
        Ok(match (&self.held, found) {
            (Held::Ints(values), _) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&values[..rows]),
                present,
            },
            (Held::Floats(values), _) => WcolColumn::F64 {
                column: id,
                values: FloatValues::F64(&values[..rows]),
                present,
            },
            (Held::Words(ids), Some(FoundValues::Words { words, .. })) => WcolColumn::DictId {
                column: id,
                ids: &ids[..rows],
                present,
                dictionary: DictRef::Shared(words),
            },
            (Held::Texts(starts, lengths), Some(FoundValues::Texts { bytes, .. })) => {
                WcolColumn::Utf8 {
                    column: id,
                    offsets: &starts[..rows],
                    lengths: Some(&lengths[..rows]),
                    bytes,
                    present,
                }
            }
            _ => return Err(format!("computed column {id} changed its kind").into()),
        })
    }
}
