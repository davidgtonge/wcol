//! A text column cast to a number, as [`wcol_data::number`] reads it.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::number::{double, integer, trimmed};
use wcol_data::{DictionaryId, FloatValues, IntValues, WcolColumn};

use super::row_text;
use crate::program::compute::CastTo;

/// The most of a text an error quotes, in characters.
const QUOTED: usize = 40;

pub(super) struct ReadNumber {
    /// The type's name where a text that is no number of it fails; none where it is NULL.
    fails_as: Option<&'static str>,
    /// The column the texts are from, if the scan reads it.
    named: Option<String>,
    rows: Rows,
}

enum Rows {
    Ints(Read<i64>),
    Floats(Read<f64>),
}

/// The last batch's rows, and what each entry of the last dictionary, `from`, is: an entry is
/// read once.
struct Read<T> {
    read: fn(&[u8]) -> Option<T>,
    rows: Vec<T>,
    entries: Vec<Option<T>>,
    from: Option<DictionaryId>,
}

impl ReadNumber {
    /// Over batches of up to `batch_rows` rows of the column `named`.
    pub(super) fn new(to: CastTo, named: Option<String>, batch_rows: usize) -> WcolResult<Self> {
        let int32 = |text: &[u8]| integer(text).filter(|&value| i32::try_from(value).is_ok());
        let (fails_as, rows) = match to {
            CastTo::Int32 => (Some("INTEGER"), Rows::Ints(Read::new(int32, batch_rows))),
            CastTo::TryInt32 => (None, Rows::Ints(Read::new(int32, batch_rows))),
            CastTo::Int64 => (Some("BIGINT"), Rows::Ints(Read::new(integer, batch_rows))),
            CastTo::TryInt64 => (None, Rows::Ints(Read::new(integer, batch_rows))),
            CastTo::Float => (Some("DOUBLE"), Rows::Floats(Read::new(double, batch_rows))),
            CastTo::TryFloat => (None, Rows::Floats(Read::new(double, batch_rows))),
            CastTo::Date(_) => return Err("not a cast of text to a number".into()),
        };
        Ok(Self {
            fails_as,
            named,
            rows,
        })
    }

    /// The number each row that `selected` keeps (all without) is, NULL where its text is none
    /// or that fails, by the first of them.
    pub(super) fn compute(
        &mut self,
        id: u32,
        input: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let nulls = &mut nulls[..rows];
        let none = match &mut self.rows {
            Rows::Ints(read) => read.compute(input, selected, nulls),
            Rows::Floats(read) => read.compute(input, selected, nulls),
        }
        .ok_or_else(|| WcolError::from(format!("computed column {id} needs text")))?;
        match (self.fails_as, none) {
            (Some(ty), Some(row)) => Err(self.failure(ty, text_of(input, row).unwrap_or(&[]))),
            _ => Ok(()),
        }
    }

    fn failure(&self, ty: &str, text: &[u8]) -> WcolError {
        let text = String::from_utf8_lossy(text);
        let quoted: String = text.chars().take(QUOTED).collect();
        let more = if quoted.len() < text.len() { "…" } else { "" };
        let of = match &self.named {
            Some(name) => format!(" in column \"{name}\""),
            None => String::new(),
        };
        let why = format!("cannot cast '{quoted}{more}'{of} to {ty}");
        WcolError::new(ErrorClass::BadInput, why)
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `nulls`.
    pub(super) fn view<'a>(&'a self, id: u32, rows: usize, nulls: &'a [u8]) -> WcolColumn<'a> {
        match &self.rows {
            Rows::Ints(read) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&read.rows[..rows]),
                nulls,
            },
            Rows::Floats(read) => WcolColumn::F64 {
                column: id,
                values: FloatValues::F64(&read.rows[..rows]),
                nulls,
            },
        }
    }
}

impl<T: Copy + Default> Read<T> {
    fn new(read: fn(&[u8]) -> Option<T>, batch_rows: usize) -> Self {
        Self {
            read,
            rows: vec![T::default(); batch_rows],
            entries: Vec::new(),
            from: None,
        }
    }

    /// Read each kept row that is not NULL, and give the first whose text is no number; `None`
    /// where the column is not of text.
    fn compute(
        &mut self,
        input: WcolColumn<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> Option<Option<usize>> {
        let read = self.read;
        Some(match input {
            WcolColumn::Utf8 { nulls: present, .. } => {
                let value = |row| read(trimmed(text_of(input, row)?));
                rows_of(&mut self.rows, present, selected, nulls, value)
            }
            WcolColumn::DictId {
                ids,
                nulls: present,
                dictionary,
                ..
            } => {
                if self.from != Some(dictionary.id()) {
                    self.from = None;
                    self.entries.clear();
                    let entries = dictionary.as_entries();
                    for at in 0..entries.len() {
                        self.entries.push(read(trimmed(entries.bytes(at)?)));
                    }
                    self.from = Some(dictionary.id());
                }
                let entries = &self.entries;
                let value = |row: usize| *entries.get(*ids.get(row)? as usize)?;
                rows_of(&mut self.rows, present, selected, nulls, value)
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => return None,
        })
    }
}

/// `value` of each kept row that is `present`, and the first that has none.
fn rows_of<T>(
    out: &mut [T],
    present: &[u8],
    selected: Option<&[u32]>,
    nulls: &mut [u8],
    value: impl Fn(usize) -> Option<T>,
) -> Option<usize> {
    let mut none = None;
    for (row, ((out, null), &present)) in out.iter_mut().zip(nulls).zip(present).enumerate() {
        *null = 0;
        if present == 0 || !selected.is_none_or(|words| is_set(words, row)) {
            continue;
        }
        match value(row) {
            Some(value) => (*out, *null) = (value, 1),
            None => none = none.or(Some(row)),
        }
    }
    none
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
