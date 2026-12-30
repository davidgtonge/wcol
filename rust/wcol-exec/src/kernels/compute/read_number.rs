//! A text column cast to a number, as [`wcol_data::number`] reads it.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::number::{double, integer};
use wcol_data::{DictRef, DictionaryId, FloatValues, IntValues, WcolBatch, WcolColumn};

use super::row_text;
use crate::program::compute::CastTo;

/// The most of a text an error quotes, in characters.
const QUOTED: usize = 40;

pub(super) struct ReadNumber {
    /// The type's name where a text that is no number of it fails; none where it is NULL.
    fails_as: Option<&'static str>,
    /// The column the texts are from, if the scan reads it.
    named: Option<String>,
    /// The number a text is, a double's bits: one loop is compiled for both types.
    read: ReadText,
    /// The last batch's.
    rows: Rows,
    /// What each entry of the last dictionary, `from`, is: an entry is read once.
    entries: Vec<Option<i64>>,
    from: Option<DictionaryId>,
}

type ReadText = fn(&[u8]) -> Option<i64>;

enum Rows {
    Ints(Vec<i64>),
    Floats(Vec<f64>),
}

impl ReadNumber {
    /// Over batches of up to `batch_rows` rows of the column `named`.
    pub(super) fn new(to: CastTo, named: Option<String>, batch_rows: usize) -> WcolResult<Self> {
        let int32 = |text: &[u8]| integer(text).filter(|&value| i32::try_from(value).is_ok());
        let bits = |text: &[u8]| double(text).map(|value| value.to_bits() as i64);
        let (name, read): (_, ReadText) = match to {
            CastTo::Int32 | CastTo::TryInt32 => ("INTEGER", int32),
            CastTo::Int64 | CastTo::TryInt64 => ("BIGINT", integer),
            CastTo::Float | CastTo::TryFloat => ("DOUBLE", bits),
            CastTo::Digits(_) | CastTo::TryDigits(_) | CastTo::Shortened(_) => {
                return Err("not a cast of text: the digits of an integer".into())
            }
        };
        let rows = match to {
            CastTo::Float | CastTo::TryFloat => Rows::Floats(vec![0.0; batch_rows]),
            _ => Rows::Ints(vec![0; batch_rows]),
        };
        Ok(Self {
            fails_as: (to != to.or_null()).then_some(name),
            named,
            read,
            rows,
            entries: Vec::new(),
            from: None,
        })
    }

    /// The number each row that `selected` keeps (all without) is, NULL where its text is none
    /// or that fails, by the first of them.
    pub(super) fn compute(
        &mut self,
        id: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let (ids, valued) = match input {
            WcolColumn::Utf8 { present, .. } => (None, present),
            WcolColumn::DictId {
                column,
                ids,
                present,
                dictionary,
            } => {
                self.read_entries(batch.dictionary_id(column, dictionary), dictionary);
                (Some(ids), present)
            }
            _ => return Err(format!("computed column {id} needs text").into()),
        };
        for (row, (present, &valued)) in present[..batch.row_count]
            .iter_mut()
            .zip(valued)
            .enumerate()
        {
            *present = 0;
            if valued == 0 || !selected.is_none_or(|words| is_set(words, row)) {
                continue;
            }
            let value = match ids {
                Some(ids) => self.entries.get(ids[row] as usize).copied().flatten(),
                None => text_of(input, row).and_then(|text| (self.read)(text)),
            };
            match (value, &mut self.rows, self.fails_as) {
                (Some(value), Rows::Ints(rows), _) => rows[row] = value,
                (Some(bits), Rows::Floats(rows), _) => rows[row] = f64::from_bits(bits as u64),
                (None, _, None) => continue,
                (None, _, Some(ty)) => {
                    return Err(self.failure(ty, text_of(input, row).unwrap_or(&[])))
                }
            }
            *present = 1;
        }
        Ok(())
    }

    #[inline(never)]
    fn read_entries(&mut self, from: DictionaryId, dictionary: DictRef<'_>) {
        if self.from == Some(from) {
            return;
        }
        let entries = dictionary.as_entries();
        self.entries.clear();
        let read = |at| (self.read)(entries.bytes(at)?);
        self.entries.extend((0..entries.len()).map(read));
        self.from = Some(from);
    }

    #[cold]
    fn failure(&self, ty: &str, text: &[u8]) -> WcolError {
        let text = String::from_utf8_lossy(text);
        let (quoted, more) = match text.char_indices().nth(QUOTED) {
            Some((end, _)) => (&text[..end], "…"),
            None => (&*text, ""),
        };
        let (of, named, end) = match &self.named {
            Some(name) => (" in column \"", &**name, "\""),
            None => ("", "", ""),
        };
        let why = format!("cannot cast '{quoted}{more}'{of}{named}{end} to {ty}");
        WcolError::new(ErrorClass::BadInput, why)
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `present`.
    pub(super) fn view<'a>(&'a self, id: u32, rows: usize, present: &'a [u8]) -> WcolColumn<'a> {
        match &self.rows {
            Rows::Ints(values) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&values[..rows]),
                present,
            },
            Rows::Floats(values) => WcolColumn::F64 {
                column: id,
                values: FloatValues::F64(&values[..rows]),
                present,
            },
        }
    }
}

fn text_of(input: WcolColumn<'_>, row: usize) -> Option<&[u8]> {
    match input {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => row_text(offsets, lengths, bytes, row),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => dictionary.as_entries().bytes(*ids.get(row)? as usize),
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => None,
    }
}

#[cfg(test)]
mod tests;
