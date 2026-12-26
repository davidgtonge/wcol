//! A plain column of gathered rows: built row by row, compared cell by cell, and written out in
//! an order.

use super::{text_end, RowSortKey};
use crate::program::types::KeyOrder;
use wcol_aggregate::Fold;
use wcol_data::error::WcolResult;
use wcol_data::OwnedWcolBatch;
use wcol_predicate::float_key::float_key;

pub(crate) enum ColData {
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bytes {
        offsets: Vec<u32>,
        bytes: Vec<u8>,
    },
    /// An integer column that outgrew `i64` somewhere: a sum.
    Wide(Vec<i128>),
}

pub(crate) struct PlainCol {
    pub(crate) id: u32,
    pub(crate) data: ColData,
    pub(crate) nulls: Vec<u8>,
}

impl PlainCol {
    /// Room for `rows` more rows, and for `text` more bytes of a string column's: all at once,
    /// so a copy holds what [`OwnedWcolBatch::gather_bytes`] counts, not its doubling.
    pub(super) fn reserve(&mut self, rows: usize, text: usize) {
        self.nulls.reserve(rows);
        match &mut self.data {
            ColData::I64(values) => values.reserve(rows),
            ColData::F64(values) => values.reserve(rows),
            ColData::Wide(values) => values.reserve(rows),
            ColData::Bytes { offsets, bytes } => {
                offsets.reserve(rows);
                bytes.reserve_exact(text);
            }
        }
    }

    /// What each of its rows takes, besides its text.
    pub(super) fn row_bytes(&self) -> usize {
        1 + match &self.data {
            ColData::I64(_) => size_of::<i64>(),
            ColData::F64(_) => size_of::<f64>(),
            ColData::Wide(_) => size_of::<i128>(),
            ColData::Bytes { .. } => size_of::<u32>(),
        }
    }

    /// Fold each row's value into its place in `folds`, whether it has one first.
    pub(super) fn fold(&self, folds: &mut [Fold]) {
        fn each(folds: &mut [Fold], nulls: &[u8], value: impl Fn(Fold, usize) -> Fold) {
            for (row, (fold, &present)) in folds.iter_mut().zip(nulls).enumerate() {
                *fold = match present {
                    0 => fold.word(0),
                    _ => value(fold.word(1), row),
                };
            }
        }
        let nulls = &self.nulls;
        match &self.data {
            ColData::I64(values) => each(folds, nulls, |fold, row| fold.word(values[row] as u64)),
            ColData::F64(values) => {
                each(folds, nulls, |fold, row| fold.word(float_key(values[row])));
            }
            ColData::Wide(values) => each(folds, nulls, |fold, row| {
                let value = values[row];
                fold.word(value as u64).word((value >> 64) as u64)
            }),
            ColData::Bytes { offsets, bytes } => each(folds, nulls, |fold, row| {
                fold.string(&bytes[offsets[row] as usize..offsets[row + 1] as usize])
            }),
        }
    }

    /// Its rows `order` names, in that order.
    pub(super) fn ordered(&self, order: &[usize]) -> WcolResult<Self> {
        let data = match &self.data {
            ColData::I64(values) => ColData::I64(order.iter().map(|&row| values[row]).collect()),
            ColData::F64(values) => ColData::F64(order.iter().map(|&row| values[row]).collect()),
            ColData::Wide(values) => ColData::Wide(order.iter().map(|&row| values[row]).collect()),
            ColData::Bytes { offsets, bytes } => {
                let span = |row: usize| offsets[row] as usize..offsets[row + 1] as usize;
                let len: usize = order.iter().map(|&row| span(row).len()).sum();
                // The last offset is the largest: if it fits, every one does.
                text_end(len, "sort string offset overflow")?;
                let mut out_offsets = Vec::with_capacity(order.len() + 1);
                let mut out_bytes = Vec::with_capacity(len);
                out_offsets.push(0);
                for &row in order {
                    out_bytes.extend_from_slice(&bytes[span(row)]);
                    out_offsets.push(out_bytes.len() as u32);
                }
                ColData::Bytes {
                    offsets: out_offsets,
                    bytes: out_bytes,
                }
            }
        };
        Ok(Self {
            id: self.id,
            data,
            nulls: order.iter().map(|&row| self.nulls[row]).collect(),
        })
    }
}

pub(crate) fn plain_col(id: u32, kind: Resolved) -> PlainCol {
    let data = match kind {
        Resolved::I64 => ColData::I64(Vec::new()),
        Resolved::F64 => ColData::F64(Vec::new()),
        Resolved::Bytes => ColData::Bytes {
            offsets: vec![0],
            bytes: Vec::new(),
        },
        Resolved::Wide => ColData::Wide(Vec::new()),
    };
    PlainCol {
        id,
        data,
        nulls: Vec::new(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Resolved {
    I64,
    F64,
    Bytes,
    Wide,
}

pub(crate) fn push_resolved_null(col: &mut PlainCol) {
    match &mut col.data {
        ColData::I64(values) => values.push(0),
        ColData::Wide(values) => values.push(0),
        ColData::F64(values) => values.push(0.0),
        ColData::Bytes { offsets, .. } => offsets.push(*offsets.last().unwrap_or(&0)),
    }
    col.nulls.push(0);
}

pub(crate) fn push_bytes(col: &mut PlainCol, value: &[u8], present: u8) -> WcolResult<()> {
    let ColData::Bytes { offsets, bytes } = &mut col.data else {
        return Err("sort column changed type".into());
    };
    bytes.extend_from_slice(value);
    offsets.push(text_end(bytes.len(), "sort string offset overflow")?);
    col.nulls.push(present);
    Ok(())
}

/// Put the rows `order` names in the order of `keys`, those tied on every key as they were.
pub(crate) fn order_rows(order: &mut [usize], columns: &[PlainCol], keys: &[(usize, RowSortKey)]) {
    order.sort_by(|&a, &b| cmp_rows(columns, keys, a, b));
}

pub(crate) fn cmp_rows(
    columns: &[PlainCol],
    keys: &[(usize, RowSortKey)],
    a: usize,
    b: usize,
) -> std::cmp::Ordering {
    for &(slot, key) in keys {
        let ord = cmp_cell(&columns[slot], a, b, key.order);
        if ord.is_ne() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

pub(crate) fn cmp_cell(col: &PlainCol, a: usize, b: usize, order: KeyOrder) -> std::cmp::Ordering {
    let pa = col.nulls[a] != 0;
    let pb = col.nulls[b] != 0;
    cmp_sort_presence(pa, pb, order, || match &col.data {
        ColData::I64(values) => values[a].cmp(&values[b]),
        ColData::Wide(values) => values[a].cmp(&values[b]),
        ColData::F64(values) => float_key(values[a]).cmp(&float_key(values[b])),
        ColData::Bytes { offsets, bytes } => {
            let left = &bytes[offsets[a] as usize..offsets[a + 1] as usize];
            let right = &bytes[offsets[b] as usize..offsets[b + 1] as usize];
            left.cmp(right)
        }
    })
}

/// Two values in `order`, by which is present and then, both present, by `values`.
pub(crate) fn cmp_sort_presence(
    left_present: bool,
    right_present: bool,
    KeyOrder {
        descending,
        nulls_first,
    }: KeyOrder,
    values: impl FnOnce() -> std::cmp::Ordering,
) -> std::cmp::Ordering {
    match (left_present, right_present) {
        (false, false) => std::cmp::Ordering::Equal,
        (false, true) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (true, false) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (true, true) => {
            let ord = values();
            if descending {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

/// `column`'s rows in `order`, a column of `out`.
pub(crate) fn push_ordered(
    out: &mut OwnedWcolBatch,
    column: &PlainCol,
    order: &[usize],
) -> WcolResult<()> {
    let PlainCol { id, data, nulls } = column.ordered(order)?;
    match data {
        ColData::I64(values) => out.push_i64_column(id, values, nulls),
        ColData::F64(values) => out.push_f64_column(id, values, nulls),
        ColData::Wide(values) => push_wide_integer_column(out, id, &values, nulls)?,
        ColData::Bytes { offsets, bytes } => out.push_utf8_column(id, offsets, bytes, nulls),
    }
    Ok(())
}

/// `values` of `column` in `order` as exact decimal text, as [`push_wide_integer_column`]
/// writes a SUM that outgrew `i64`: one that did in some row, in `order` or not.
pub(crate) fn push_decimal_text(
    batch: &mut OwnedWcolBatch,
    column: &PlainCol,
    values: &[i128],
    order: &[usize],
) -> WcolResult<()> {
    let rows = order.iter().map(|&row| (values[row], column.nulls[row]));
    let (offsets, bytes) = decimal_text(rows)?;
    let nulls = order.iter().map(|&row| column.nulls[row]).collect();
    batch.push_utf8_column(column.id, offsets, bytes, nulls);
    Ok(())
}

/// An integer column that may outgrow `i64`: `i64` when every value fits, else exact
/// decimal text (DuckDB's HUGEINT for a SUM), never a rounded float. A sort over rows reads
/// such text back as integers where its plan names the column
/// ([`GatheredRows::gather`](super::GatheredRows::gather)), so ORDER BY stays numeric.
pub(super) fn push_wide_integer_column(
    batch: &mut OwnedWcolBatch,
    column: u32,
    values: &[i128],
    valid: Vec<u8>,
) -> WcolResult<()> {
    if values.iter().all(|value| i64::try_from(*value).is_ok()) {
        batch.push_i64_column(column, values.iter().map(|v| *v as i64).collect(), valid);
        return Ok(());
    }
    let (offsets, bytes) = decimal_text(values.iter().copied().zip(valid.iter().copied()))?;
    batch.push_utf8_column(column, offsets, bytes, valid);
    Ok(())
}

/// Each row's value, where it is present, as decimal text: the rows' offsets and bytes.
fn decimal_text(rows: impl Iterator<Item = (i128, u8)>) -> WcolResult<(Vec<u32>, Vec<u8>)> {
    let mut offsets = Vec::with_capacity(rows.size_hint().0 + 1);
    offsets.push(0);
    let mut bytes = Vec::new();
    for (value, present) in rows {
        if present != 0 {
            bytes.extend_from_slice(value.to_string().as_bytes());
        }
        offsets.push(text_end(bytes.len(), "aggregate text exceeds 4 GiB")?);
    }
    Ok((offsets, bytes))
}
