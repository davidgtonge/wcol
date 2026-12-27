//! `CASE WHEN .. THEN .. ELSE .. END` ([`ColumnExpr::Case`]) as masks: each branch's
//! predicates mark, of the selected rows no branch before it took, those they all hold on, and
//! the rows none took are the `ELSE`'s. Each value then writes its rows in one loop over its
//! mask, its column's type matched once outside it. Text whose values are all dictionaries
//! stays one: theirs back to back, built again only when one of them changes, each row's id
//! moved by where its value's dictionary starts. Other text is written as plain rows in two
//! passes, each row's length and then its bytes, into a buffer sized once a batch.
//!
//! [`ColumnExpr::Case`]: crate::program::compute::ColumnExpr::Case

use std::sync::Arc;

use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_data::mask::{clear_tail, for_each_set, words_for};
use wcol_data::{
    utf8_span, DictEntries, DictRef, DictionaryId, Entries, EntryKind, FloatValues, IntValues,
    WcolBatch, WcolColumn,
};

use super::read_column;
use super::text::make_room;
use crate::kernels::filter::BatchFilter;
use crate::kernels::sort::text_end;
use crate::program::compute::{Branch, Type};

pub struct Case {
    /// Each branch's predicates, whose mask after a batch marks the rows the branch took.
    whens: Vec<BatchFilter>,
    /// Each branch's value, then the `ELSE`'s if there is one.
    values: Vec<u32>,
    /// The selected rows of the last batch no branch took: the `ELSE`'s.
    rest: Vec<u32>,
    rows: Rows,
}

/// Where a `CASE` holds the last batch's rows, of its type.
enum Rows {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Text(Box<Text>),
}

struct Text {
    /// Plain rows: a leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    /// The most a batch's plain rows hold: each value's most.
    most: usize,
    /// Rows of the joined dictionary: their ids in it.
    ids: Vec<u32>,
    /// Where each value's dictionary starts in the joined one.
    bases: Vec<u32>,
    /// The values' dictionaries the joined one holds, while it is held.
    joined_from: Vec<DictionaryId>,
    held: Held,
}

enum Held {
    Plain,
    Joined(DictEntries),
}

impl Case {
    /// What a `CASE` of `values` values holds besides its rows, dictionary and predicates: of
    /// text, with where each value's dictionary starts and which it is.
    pub fn own_bytes(values: usize) -> usize {
        let listed = 2 * size_of::<u32>() + size_of::<DictionaryId>();
        size_of::<Self>() + size_of::<Text>() + values * listed
    }

    /// `branches` and `otherwise` of type `of`, predicates on `catalog`'s columns, over
    /// batches of up to `batch_rows` rows whose plain text rows take at most `most` bytes.
    pub fn new(
        branches: &[Branch],
        otherwise: Option<u32>,
        of: Type,
        catalog: &[CatalogColumn],
        batch_rows: usize,
        most: usize,
    ) -> WcolResult<Self> {
        // Exact, as a floor counts them.
        let mut whens = Vec::with_capacity(branches.len());
        for branch in branches {
            let when = BatchFilter::from_predicates(&branch.when, catalog, batch_rows)?;
            whens.push(when.ok_or("a CASE predicate the batch kernel does not run")?);
        }
        let values: Vec<u32> = branches.iter().map(|b| b.then).chain(otherwise).collect();
        let rows = match of {
            Type::Int => Rows::Int(vec![0; batch_rows]),
            Type::Float => Rows::Float(vec![0.0; batch_rows]),
            Type::Text => Rows::Text(Box::new(Text {
                offsets: vec![0; batch_rows + 1],
                bytes: Vec::new(),
                most,
                ids: vec![0; batch_rows],
                bases: vec![0; values.len()],
                joined_from: Vec::with_capacity(values.len()),
                held: Held::Plain,
            })),
        };
        Ok(Self {
            whens,
            values,
            rest: Vec::with_capacity(words_for(batch_rows)),
            rows,
        })
    }

    /// Compute column `column` for `batch`'s rows that `selected` keeps (all without), and
    /// their presence into `nulls`: a row no branch takes and no `ELSE` gives is NULL, and so
    /// is one not selected. `batch` lends the columns before it.
    pub fn compute(
        &mut self,
        column: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let Self {
            whens,
            values,
            rest,
            rows: out,
        } = self;
        kept_rows(rest, selected, rows);
        for when in whens.iter_mut() {
            let took = when.select(batch, Some(rest))?;
            rest.iter_mut()
                .zip(took)
                .for_each(|(rest, took)| *rest &= !took);
        }
        let nulls = &mut nulls[..rows];
        nulls.fill(0);
        let taken = |at: usize| whens.get(at).map_or(&rest[..], BatchFilter::mask);
        let value = |at: usize| read_column(batch, values[at]);
        let needs = |what: &str| format!("CASE column {column} needs {what}");
        match out {
            Rows::Int(out) => {
                for at in 0..values.len() {
                    each_int(value(at)?, taken(at), |row, int, present| {
                        out[row] = int;
                        nulls[row] = present;
                    })
                    .map_err(needs)?;
                }
                Ok(())
            }
            Rows::Float(out) => {
                for at in 0..values.len() {
                    each_float(value(at)?, taken(at), |row, float, present| {
                        out[row] = float;
                        nulls[row] = present;
                    })
                    .map_err(needs)?;
                }
                Ok(())
            }
            Rows::Text(text) => text.compute(column, batch, values.len(), value, taken, nulls),
        }
    }

    /// Column `column`'s last batch of `rows` rows, whose presence is `nulls`.
    pub fn view<'a>(&'a self, column: u32, rows: usize, nulls: &'a [u8]) -> WcolColumn<'a> {
        match &self.rows {
            Rows::Int(values) => WcolColumn::I64 {
                column,
                values: IntValues::I64(&values[..rows]),
                nulls,
            },
            Rows::Float(values) => WcolColumn::F64 {
                column,
                values: FloatValues::F64(&values[..rows]),
                nulls,
            },
            Rows::Text(text) => match &text.held {
                Held::Plain => WcolColumn::Utf8 {
                    column,
                    offsets: &text.offsets[..rows + 1],
                    lengths: None,
                    bytes: &text.bytes,
                    nulls,
                },
                Held::Joined(dictionary) => WcolColumn::DictId {
                    column,
                    ids: &text.ids[..rows],
                    nulls,
                    dictionary: DictRef::Shared(dictionary),
                },
            },
        }
    }
}

impl Text {
    /// The rows of `count` values, the column `value(at)` of each taking the rows `taken(at)`
    /// marks: a dictionary when all are dictionaries, else plain.
    fn compute<'a>(
        &mut self,
        column: u32,
        batch: &WcolBatch<'_>,
        count: usize,
        value: impl Fn(usize) -> WcolResult<WcolColumn<'a>>,
        taken: impl Fn(usize) -> &'a [u32],
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let needs = |what: &str| format!("CASE column {column} needs {what}");
        let dictionary = |at: usize| match value(at) {
            Ok(WcolColumn::DictId {
                column, dictionary, ..
            }) if dictionary.as_entries().kind() == EntryKind::Bytes => Some((
                batch.dictionary_id(column, dictionary),
                dictionary.as_entries(),
            )),
            _ => None,
        };
        if (0..count).all(|at| dictionary(at).is_some()) {
            self.join(count, dictionary)?;
            let rows = nulls.len();
            let ids = &mut self.ids[..rows];
            ids.fill(0);
            for at in 0..count {
                let WcolColumn::DictId {
                    ids: from,
                    nulls: present,
                    ..
                } = value(at)?
                else {
                    return Err(needs("a dictionary").into());
                };
                let base = self.bases[at];
                for_each_set(taken(at), |row| {
                    // A NULL row's id may be any the scanner left.
                    ids[row] = base.wrapping_add(from[row]);
                    nulls[row] = present[row];
                });
            }
            return Ok(());
        }
        self.held = Held::Plain;
        let rows = nulls.len();
        let offsets = &mut self.offsets[..rows + 1];
        offsets.fill(0);
        for at in 0..count {
            // A row's length, its end once summed, fits the u32 of a batch's offsets.
            each_text(value(at)?, taken(at), |row, text, present| {
                offsets[row + 1] = text.len() as u32;
                nulls[row] = present;
            })
            .map_err(needs)?;
        }
        let most = self.most;
        summed(offsets, &mut self.bytes, most).map_err(|end| {
            format!("CASE column {column}'s text of {end} bytes is past its {most}")
        })?;
        let (offsets, bytes) = (&*offsets, &mut self.bytes);
        for at in 0..count {
            each_text(value(at)?, taken(at), |row, text, _| {
                bytes[offsets[row] as usize..offsets[row + 1] as usize].copy_from_slice(text);
            })
            .map_err(needs)?;
        }
        Ok(())
    }

    /// Hold the `count` values' dictionaries, each `dictionary(at)` by its id, back to back,
    /// unless they are the ones held. The last joined goes first, so at most one is held.
    fn join<'a>(
        &mut self,
        count: usize,
        dictionary: impl Fn(usize) -> Option<(DictionaryId, Entries<'a>)>,
    ) -> WcolResult<()> {
        let held = matches!(self.held, Held::Joined(_))
            && (0..count)
                .all(|at| dictionary(at).is_some_and(|(id, _)| id == self.joined_from[at]));
        if held {
            return Ok(());
        }
        self.held = Held::Plain;
        self.joined_from.clear();
        let parts = || {
            (0..count)
                .filter_map(&dictionary)
                .map(|(_, entries)| entries)
        };
        let used = |entries: Entries<'_>| match entries {
            Entries::Bytes(ends, _) => ends.last().map_or(0, |&end| end as usize),
            _ => 0,
        };
        // Summed as `u64`: values may name one dictionary, so where `usize` is 32 bits their
        // lengths would wrap before they were refused.
        let (entries, bytes) = parts().fold((0u64, 0u64), |(n, len), e| {
            (n + e.len() as u64, len + used(e) as u64)
        });
        text_end(entries.max(bytes), "a CASE's dictionary past 4 GiB")?;
        let mut all_ends = Vec::with_capacity(entries as usize);
        let mut all = Vec::with_capacity(bytes as usize);
        for at in 0..count {
            let (id, part) = dictionary(at).ok_or("a CASE value that is not a dictionary")?;
            let Entries::Bytes(ends, from) = part else {
                return Err("a CASE dictionary that is not text".into());
            };
            // Both fit a u32, checked above.
            self.bases[at] = all_ends.len() as u32;
            let base = all.len() as u32;
            all.extend_from_slice(&from[..used(part)]);
            all_ends.extend(ends.iter().map(|&end| base + end));
            self.joined_from.push(id);
        }
        self.held = Held::Joined(DictEntries::Bytes {
            ends: Arc::new(all_ends),
            bytes: Arc::new(all),
        });
        Ok(())
    }
}

/// The words of the rows of `rows` that `selected` keeps (all without) into `mask`.
pub(super) fn kept_rows(mask: &mut Vec<u32>, selected: Option<&[u32]>, rows: usize) {
    let words = words_for(rows);
    mask.clear();
    match selected {
        Some(selected) => {
            mask.extend_from_slice(&selected[..selected.len().min(words)]);
            mask.resize(words, 0);
        }
        None => mask.resize(words, u32::MAX),
    }
    clear_tail(mask, rows);
}

/// Each row's length in `offsets`, after its leading 0, summed into its end, and `bytes` the
/// room for them all, of their length ([`make_room`]); or the bytes in all, past `most`.
/// Summed as `u64`: rows may name one value, so where `usize` is 32 bits their lengths would
/// wrap before they were refused.
pub(super) fn summed(offsets: &mut [u32], bytes: &mut Vec<u8>, most: usize) -> Result<(), u64> {
    let mut end = 0u64;
    for offset in &mut offsets[1..] {
        end += u64::from(*offset);
        *offset = end as u32;
    }
    if end > most as u64 || u32::try_from(end).is_err() {
        return Err(end);
    }
    let end = end as usize;
    make_room(bytes, end);
    bytes.resize(end, 0);
    Ok(())
}

/// Each integer row of `column` that `mask` marks, as `put` takes it: its row, value (0 when
/// NULL) and presence.
pub(super) fn each_int(
    column: WcolColumn<'_>,
    mask: &[u32],
    mut put: impl FnMut(usize, i64, u8),
) -> Result<(), &'static str> {
    match column {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            nulls,
            ..
        } => for_each_set(mask, |row| put(row, values[row], nulls[row])),
        WcolColumn::I64 {
            values: IntValues::I32(values),
            nulls,
            ..
        } => for_each_set(mask, |row| put(row, i64::from(values[row]), nulls[row])),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            if !matches!(entries, Entries::Int32(_) | Entries::Int64(_)) {
                return Err("integers");
            }
            let mut missing = false;
            for_each_set(mask, |row| {
                let int = entries.int(ids[row] as usize);
                missing |= int.is_none() && nulls[row] != 0;
                put(row, int.unwrap_or(0), nulls[row]);
            });
            if missing {
                return Err("its dictionary's entries");
            }
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::F64 { .. }
        | WcolColumn::Utf8 { .. } => return Err("integers"),
    }
    Ok(())
}

/// Each float row of `column` that `mask` marks, as `put` takes it: its row, value (0 when
/// NULL) and presence.
pub(super) fn each_float(
    column: WcolColumn<'_>,
    mask: &[u32],
    mut put: impl FnMut(usize, f64, u8),
) -> Result<(), &'static str> {
    match column {
        WcolColumn::F64 {
            values: FloatValues::F64(values),
            nulls,
            ..
        } => for_each_set(mask, |row| put(row, values[row], nulls[row])),
        WcolColumn::F64 {
            values: FloatValues::F32(values),
            nulls,
            ..
        } => for_each_set(mask, |row| put(row, f64::from(values[row]), nulls[row])),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            if !matches!(entries, Entries::Float(_) | Entries::Double(_)) {
                return Err("floats");
            }
            let mut missing = false;
            for_each_set(mask, |row| {
                let float = entries.float(ids[row] as usize);
                missing |= float.is_none() && nulls[row] != 0;
                put(row, float.unwrap_or(0.0), nulls[row]);
            });
            if missing {
                return Err("its dictionary's entries");
            }
        }
        WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. } => return Err("floats"),
    }
    Ok(())
}

/// Each text row of `column` that `mask` marks, as `put` takes it: its row, text (empty when
/// NULL) and presence.
pub(super) fn each_text(
    column: WcolColumn<'_>,
    mask: &[u32],
    mut put: impl FnMut(usize, &[u8], u8),
) -> Result<(), &'static str> {
    match column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => for_each_set(mask, |row| match nulls[row] {
            0 => put(row, &[], 0),
            present => put(row, utf8_span(offsets, lengths, bytes, row), present),
        }),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Bytes {
                return Err("text");
            }
            let mut missing = false;
            for_each_set(mask, |row| match nulls[row] {
                0 => put(row, &[], 0),
                present => {
                    let text = entries.bytes(ids[row] as usize);
                    missing |= text.is_none();
                    put(row, text.unwrap_or_default(), present);
                }
            });
            if missing {
                return Err("its dictionary's entries");
            }
        }
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => return Err("text"),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
