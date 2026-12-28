//! Integer expressions of one input: a part of a timestamp, a text's length, a constant.

use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_data::{DictEntries, DictRef, DictionaryId, Entries, IntValues, WcolBatch, WcolColumn};

/// What an integer column holds of its input's rows.
#[derive(Clone, Copy)]
pub(super) enum IntOf {
    /// Nothing: its rows are a constant's, written once.
    Nothing,
    MinuteOfHour,
    ByteLength,
    CharLength,
}

pub(super) struct Ints {
    of: IntOf,
    /// The last batch's rows, when they are plain ([`Held::Plain`]).
    pub(super) values: Vec<i64>,
    pub(super) held: Held,
}

/// How an integer column holds the last batch's rows.
pub(super) enum Held {
    /// In its values and presence.
    Plain,
    /// As its input's ids and presence, over `dictionary`, computed entry by entry from the input
    /// dictionary `from`, and kept while the input's batches have it.
    Derived {
        from: DictionaryId,
        dictionary: DictEntries,
    },
}

impl Ints {
    pub(super) fn new(of: IntOf, value: i64, batch_rows: usize) -> Self {
        Self {
            of,
            values: vec![value; batch_rows],
            held: Held::Plain,
        }
    }

    pub(super) fn compute(
        &mut self,
        id: u32,
        input: Option<WcolColumn<'_>>,
        batch: &WcolBatch<'_>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let column = Out { id, present };
        let input = || input.ok_or_else(|| format!("computed column {id} has no input"));
        match self.of {
            IntOf::Nothing => Ok(()),
            IntOf::MinuteOfHour => self.map_int(column, input()?, batch, |seconds| {
                seconds.rem_euclid(3600) / 60
            }),
            IntOf::ByteLength => self.byte_length(column, input()?, batch),
            IntOf::CharLength => self.char_length(column, input()?, batch),
        }
    }

    /// `f` of each integer row, which cannot fail, so it runs over every row; a dictionary's
    /// once an entry. Only the minute of an hour is such an `f`.
    fn map_int(
        &mut self,
        Out { id, present }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        f: impl Fn(i64) -> i64,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::I64 {
                values,
                present: valued,
                ..
            } => {
                let out = &mut self.values[..rows];
                match values {
                    IntValues::I64(v) => out.iter_mut().zip(v).for_each(|(o, &x)| *o = f(x)),
                    IntValues::I32(v) => {
                        out.iter_mut()
                            .zip(v)
                            .for_each(|(o, &x)| *o = f(i64::from(x)));
                    }
                    IntValues::Bools(v) => {
                        out.iter_mut()
                            .zip(v)
                            .for_each(|(o, &x)| *o = f(i64::from(x)));
                    }
                }
                present[..rows].copy_from_slice(&valued[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId {
                column, dictionary, ..
            } => self.derive(
                id,
                batch.dictionary_id(column, dictionary),
                dictionary,
                |entries, at| entries.int(at).map(&f).ok_or("an integer dictionary entry"),
            ),
            WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. } => {
                Err(format!("computed column {id} needs integers").into())
            }
        }
    }

    fn byte_length(
        &mut self,
        Out { id, present }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                present: valued,
                ..
            } => {
                let out = &mut self.values[..rows];
                match lengths {
                    Some(lengths) => out
                        .iter_mut()
                        .zip(lengths)
                        .for_each(|(o, &len)| *o = i64::from(len)),
                    // Rows the scanner left unset may hold any offsets: wrapping, not failing.
                    None => out
                        .iter_mut()
                        .zip(offsets.windows(2))
                        .for_each(|(o, ends)| *o = i64::from(ends[1].wrapping_sub(ends[0]))),
                }
                present[..rows].copy_from_slice(&valued[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId {
                column, dictionary, ..
            } => self.derive(
                id,
                batch.dictionary_id(column, dictionary),
                dictionary,
                |entries, at| {
                    let bytes = entries.bytes(at).ok_or("a text dictionary entry")?;
                    Ok(bytes.len() as i64)
                },
            ),
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }

    /// Each row's characters ([`char_count`]). A row whose span lies outside its bytes, as one
    /// the scanner left unset may, counts none.
    fn char_length(
        &mut self,
        Out { id, present }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                present: valued,
                ..
            } => {
                let out = &mut self.values[..rows];
                let count = |span: Option<&[u8]>| span.map_or(0, char_count);
                match lengths {
                    Some(lengths) => out.iter_mut().zip(offsets.iter().zip(lengths)).for_each(
                        |(o, (&start, &len))| {
                            let span = bytes.get(start as usize..);
                            *o = count(span.and_then(|rest| rest.get(..len as usize)));
                        },
                    ),
                    None => out
                        .iter_mut()
                        .zip(offsets.windows(2))
                        .for_each(|(o, ends)| {
                            *o = count(bytes.get(ends[0] as usize..ends[1] as usize));
                        }),
                }
                present[..rows].copy_from_slice(&valued[..rows]);
                self.held = Held::Plain;
                Ok(())
            }
            WcolColumn::DictId {
                column, dictionary, ..
            } => self.derive(
                id,
                batch.dictionary_id(column, dictionary),
                dictionary,
                |entries, at| {
                    entries
                        .bytes(at)
                        .map(char_count)
                        .ok_or("a text dictionary entry")
                },
            ),
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }

    /// Hold the rows as `dictionary`'s ids over its entries mapped by `entry`, computed once
    /// for each dictionary, by its id `from`. The last one's goes first, so at most one is held.
    fn derive(
        &mut self,
        column: u32,
        from: DictionaryId,
        dictionary: DictRef<'_>,
        entry: impl Fn(Entries<'_>, usize) -> Result<i64, &'static str>,
    ) -> WcolResult<()> {
        if !matches!(self.held, Held::Derived { from: had, .. } if had == from) {
            self.held = Held::Plain;
            let entries = dictionary.as_entries();
            let mut bytes = Vec::with_capacity(entries.len() * size_of::<i64>());
            for at in 0..entries.len() {
                let value = entry(entries, at)
                    .map_err(|what| format!("computed column {column} needs {what}"))?;
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            let dictionary = DictEntries::Int64(Arc::new(bytes));
            self.held = Held::Derived { from, dictionary };
        }
        Ok(())
    }
}

/// The characters of UTF-8 `bytes`, as DuckDB's `length` counts them: Unicode code points,
/// the bytes that do not continue one (`0b10xx_xxxx`), counted in one loop without decoding.
fn char_count(bytes: &[u8]) -> i64 {
    bytes.iter().filter(|&&byte| (byte as i8) >= -0x40).count() as i64
}

/// A column's id and the presence its rows write.
struct Out<'a> {
    id: u32,
    present: &'a mut [u8],
}
