//! Integer expressions of one input: a part of a timestamp, a text's length, a constant.

use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_data::{DictEntries, DictRef, DictionaryId, Entries, IntValues, WcolBatch, WcolColumn};

use crate::program::compute::ColumnExpr;

pub(super) struct Ints {
    expr: ColumnExpr,
    /// The last batch's rows, when they are plain ([`Held::Plain`]).
    pub(super) values: Vec<i64>,
    pub(super) held: Held,
}

/// How an integer column holds the last batch's rows.
pub(super) enum Held {
    /// In its values and nulls.
    Plain,
    /// As its input's ids and nulls, over `dictionary`, computed entry by entry from the input
    /// dictionary `from`, and kept while the input's batches have it.
    Derived {
        from: DictionaryId,
        dictionary: DictEntries,
    },
}

impl Ints {
    pub(super) fn new(expr: &ColumnExpr, value: i64, batch_rows: usize) -> Self {
        Self {
            expr: expr.clone(),
            values: vec![value; batch_rows],
            held: Held::Plain,
        }
    }

    pub(super) fn compute(
        &mut self,
        id: u32,
        input: Option<WcolColumn<'_>>,
        batch: &WcolBatch<'_>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let column = Out { id, nulls };
        match (&self.expr, input) {
            (ColumnExpr::Constant(_), _) => Ok(()),
            (ColumnExpr::RowId, _) => Err(format!("row id {id} is the source's to fill").into()),
            (ColumnExpr::MinuteOfHour { .. }, Some(input)) => {
                self.map_int(column, input, batch, |seconds| {
                    seconds.rem_euclid(3600) / 60
                })
            }
            (ColumnExpr::ByteLength { .. }, Some(input)) => self.byte_length(column, input, batch),
            (ColumnExpr::CharLength { .. }, Some(input)) => self.char_length(column, input, batch),
            (
                ColumnExpr::MapText { .. }
                | ColumnExpr::Case { .. }
                | ColumnExpr::Arith { .. }
                | ColumnExpr::Cast { .. }
                | ColumnExpr::Math { .. }
                | ColumnExpr::Round { .. }
                | ColumnExpr::Compare { .. }
                | ColumnExpr::Day { .. }
                | ColumnExpr::DatePart { .. }
                | ColumnExpr::DateTrunc { .. }
                | ColumnExpr::DateSub { .. }
                | ColumnExpr::AddInterval { .. }
                | ColumnExpr::Strftime { .. }
                | ColumnExpr::Fingerprint { .. }
                | ColumnExpr::FingerprintHigh { .. }
                | ColumnExpr::Concat { .. },
                _,
            ) => Err(format!("computed column {id} is not an integer expression").into()),
            (_, None) => Err(format!("computed column {id} has no input").into()),
        }
    }

    /// `f` of each integer row, which cannot fail, so it runs over every row; a dictionary's
    /// once an entry. Only the minute of an hour is such an `f`.
    fn map_int(
        &mut self,
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        f: impl Fn(i64) -> i64,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::I64 {
                values,
                nulls: present,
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
                nulls[..rows].copy_from_slice(&present[..rows]);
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
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                nulls: present,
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
                nulls[..rows].copy_from_slice(&present[..rows]);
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
        Out { id, nulls }: Out<'_>,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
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
                nulls[..rows].copy_from_slice(&present[..rows]);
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

/// A column's id and the nulls its rows write.
struct Out<'a> {
    id: u32,
    nulls: &'a mut [u8],
}
