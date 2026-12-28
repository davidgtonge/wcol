//! A plain column of gathered rows: built row by row, compared cell by cell, and written out in
//! an order.

use super::{text_end, RowSortKey};
use crate::program::types::KeyOrder;
use wcol_aggregate::Fold;
use wcol_data::error::WcolResult;
use wcol_data::float_key::float_key;
use wcol_data::OwnedColumn;

pub(crate) enum ColData {
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bytes {
        offsets: Vec<u32>,
        bytes: Vec<u8>,
    },
    /// An integer column that outgrew `i64` somewhere: a sum.
    Wide(Vec<i128>),
    /// A text column a window added, whose texts are those of the other columns gathered: the one
    /// at place `of` among them, at each of `rows`, or for [`OWN_DEFAULT`] the one at `default`,
    /// at the row itself. So it holds no text, whatever its rows'.
    Picked {
        of: usize,
        default: Option<usize>,
        rows: Vec<u32>,
    },
}

/// The row of a [`ColData::Picked`] that has the default's text.
pub(crate) const OWN_DEFAULT: u32 = u32::MAX;

pub(crate) struct PlainCol {
    pub(crate) id: u32,
    pub(crate) data: ColData,
    pub(crate) present: Vec<u8>,
}

impl PlainCol {
    /// Room for `rows` more rows, and for `text` more bytes of a string column's: all at once,
    /// so a copy holds what [`OwnedWcolBatch::gather_bytes`] counts, not its doubling.
    pub(super) fn reserve(&mut self, rows: usize, text: usize) {
        self.present.reserve(rows);
        match &mut self.data {
            ColData::I64(values) => values.reserve(rows),
            ColData::F64(values) => values.reserve(rows),
            ColData::Wide(values) => values.reserve(rows),
            ColData::Bytes { offsets, bytes } => {
                offsets.reserve(rows);
                bytes.reserve_exact(text);
            }
            ColData::Picked { rows: picked, .. } => picked.reserve(rows),
        }
    }

    /// What each of its rows takes, besides its text.
    pub(super) fn row_bytes(&self) -> usize {
        1 + match &self.data {
            ColData::I64(_) => size_of::<i64>(),
            ColData::F64(_) => size_of::<f64>(),
            ColData::Wide(_) => size_of::<i128>(),
            ColData::Bytes { .. } | ColData::Picked { .. } => size_of::<u32>(),
        }
    }

    /// Whether it is of texts.
    pub(super) fn is_text(&self) -> bool {
        matches!(self.data, ColData::Bytes { .. } | ColData::Picked { .. })
    }

    /// Its text at `row`, one of `columns`: none for a NULL, or where it is not of texts.
    pub(super) fn text<'a>(&'a self, columns: &'a [Self], row: usize) -> &'a [u8] {
        match &self.data {
            ColData::Bytes { offsets, bytes } => {
                &bytes[offsets[row] as usize..offsets[row + 1] as usize]
            }
            ColData::Picked { of, default, rows } if self.present[row] != 0 => {
                match (rows[row], default) {
                    (OWN_DEFAULT, Some(default)) => columns[*default].text(columns, row),
                    (picked, _) => columns[*of].text(columns, picked as usize),
                }
            }
            _ => &[],
        }
    }

    /// Fold the value of each row of it, one of `columns`, into its place in `folds`, whether it
    /// has one first.
    pub(super) fn fold(&self, columns: &[Self], folds: &mut [Fold]) {
        fn each(folds: &mut [Fold], present: &[u8], value: impl Fn(Fold, usize) -> Fold) {
            for (row, (fold, &present)) in folds.iter_mut().zip(present).enumerate() {
                *fold = match present {
                    0 => fold.word(0),
                    _ => value(fold.word(1), row),
                };
            }
        }
        let present = &self.present;
        match &self.data {
            ColData::I64(values) => each(folds, present, |fold, row| fold.word(values[row] as u64)),
            ColData::F64(values) => {
                each(folds, present, |fold, row| {
                    fold.word(float_key(values[row]))
                });
            }
            ColData::Wide(values) => each(folds, present, |fold, row| {
                let value = values[row];
                fold.word(value as u64).word((value >> 64) as u64)
            }),
            ColData::Bytes { .. } | ColData::Picked { .. } => {
                each(folds, present, |fold, row| {
                    fold.string(self.text(columns, row))
                });
            }
        }
    }

    /// The rows `order` names of it, one of `columns`, in that order.
    pub(super) fn ordered(&self, columns: &[Self], order: &[usize]) -> WcolResult<Self> {
        let data = match &self.data {
            ColData::I64(values) => ColData::I64(order.iter().map(|&row| values[row]).collect()),
            ColData::F64(values) => ColData::F64(order.iter().map(|&row| values[row]).collect()),
            ColData::Wide(values) => ColData::Wide(order.iter().map(|&row| values[row]).collect()),
            ColData::Bytes { .. } | ColData::Picked { .. } => {
                let text = |row| self.text(columns, row);
                let len: usize = order.iter().map(|&row| text(row).len()).sum();
                // The last offset is the largest: if it fits, every one does.
                text_end(len, "sort string offset overflow")?;
                let mut out_offsets = Vec::with_capacity(order.len() + 1);
                let mut out_bytes = Vec::with_capacity(len);
                out_offsets.push(0);
                for &row in order {
                    out_bytes.extend_from_slice(text(row));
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
            present: order.iter().map(|&row| self.present[row]).collect(),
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
        present: Vec::new(),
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
        ColData::Picked { rows, .. } => rows.push(0),
    }
    col.present.push(0);
}

pub(crate) fn push_bytes(col: &mut PlainCol, value: &[u8], present: u8) -> WcolResult<()> {
    let ColData::Bytes { offsets, bytes } = &mut col.data else {
        return Err("sort column changed type".into());
    };
    bytes.extend_from_slice(value);
    offsets.push(text_end(bytes.len(), "sort string offset overflow")?);
    col.present.push(present);
    Ok(())
}

/// Put the rows `order` names in the order of `keys`, those tied on every key as they were: by the
/// first key, then those tied on it by the rest. So most rows are compared on one column, and
/// one of integers, as dates and timestamps are, by its values alone.
pub(crate) fn order_rows(order: &mut [usize], columns: &[PlainCol], keys: &[(usize, RowSortKey)]) {
    let Some((&(slot, RowSortKey { order: by, .. }), rest)) = keys.split_first() else {
        return;
    };
    let column = &columns[slot];
    match &column.data {
        ColData::I64(values) if order.iter().all(|&row| column.present[row] != 0) => {
            // An integer is less than another where its complement is greater.
            let flip = if by.descending { -1 } else { 0 };
            order.sort_by_key(|&row| values[row] ^ flip);
        }
        _ => order.sort_by(|&a, &b| cmp_cell(columns, column, a, b, by)),
    }
    if rest.is_empty() {
        return;
    }
    for tied in order.chunk_by_mut(|&a, &b| cmp_cell(columns, column, a, b, by).is_eq()) {
        if tied.len() > 1 {
            order_rows(tied, columns, rest);
        }
    }
}

pub(crate) fn cmp_rows(
    columns: &[PlainCol],
    keys: &[(usize, RowSortKey)],
    a: usize,
    b: usize,
) -> std::cmp::Ordering {
    for &(slot, key) in keys {
        let ord = cmp_cell(columns, &columns[slot], a, b, key.order);
        if ord.is_ne() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

/// The values at rows `a` and `b` of `col`, one of `columns`, in `order`.
pub(crate) fn cmp_cell(
    columns: &[PlainCol],
    col: &PlainCol,
    a: usize,
    b: usize,
    order: KeyOrder,
) -> std::cmp::Ordering {
    let pa = col.present[a] != 0;
    let pb = col.present[b] != 0;
    cmp_sort_presence(pa, pb, order, || match &col.data {
        ColData::I64(values) => values[a].cmp(&values[b]),
        ColData::Wide(values) => values[a].cmp(&values[b]),
        ColData::F64(values) => float_key(values[a]).cmp(&float_key(values[b])),
        ColData::Bytes { offsets, bytes } => {
            let left = &bytes[offsets[a] as usize..offsets[a + 1] as usize];
            let right = &bytes[offsets[b] as usize..offsets[b + 1] as usize];
            left.cmp(right)
        }
        ColData::Picked { .. } => col.text(columns, a).cmp(col.text(columns, b)),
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

/// The rows in `order` of `column`, one of `columns`.
pub(crate) fn ordered(
    columns: &[PlainCol],
    column: &PlainCol,
    order: &[usize],
) -> WcolResult<OwnedColumn> {
    let PlainCol { id, data, present } = column.ordered(columns, order)?;
    Ok(match data {
        ColData::I64(values) => OwnedColumn::i64(id, values, present),
        ColData::F64(values) => OwnedColumn::f64(id, values, present),
        ColData::Wide(values) => wide_integers(id, &values, present)?,
        ColData::Bytes { offsets, bytes } => OwnedColumn::utf8(id, offsets, bytes, present),
        ColData::Picked { .. } => return Err("ordered rows of another column's texts".into()),
    })
}

/// `values` of `column` in `order` as exact decimal text, as [`wide_integers`] writes a SUM
/// that outgrew `i64`: one that did in some row, in `order` or not.
pub(crate) fn ordered_decimals(
    column: &PlainCol,
    values: &[i128],
    order: &[usize],
) -> WcolResult<OwnedColumn> {
    let rows = order.iter().map(|&row| (values[row], column.present[row]));
    let (offsets, bytes) = decimal_text(rows)?;
    let present = order.iter().map(|&row| column.present[row]).collect();
    Ok(OwnedColumn::utf8(column.id, offsets, bytes, present))
}

/// An integer column that may outgrow `i64`: `i64` when every value fits, else exact
/// decimal text (DuckDB's HUGEINT for a SUM), never a rounded float. A sort over rows reads
/// such text back as integers where its plan names the column
/// ([`GatheredRows::gather`](super::GatheredRows::gather)), so ORDER BY stays numeric.
fn wide_integers(column: u32, values: &[i128], valid: Vec<u8>) -> WcolResult<OwnedColumn> {
    if values.iter().all(|value| i64::try_from(*value).is_ok()) {
        let values = values.iter().map(|v| *v as i64).collect();
        return Ok(OwnedColumn::i64(column, values, valid));
    }
    let (offsets, bytes) = decimal_text(values.iter().copied().zip(valid.iter().copied()))?;
    Ok(OwnedColumn::utf8(column, offsets, bytes, valid))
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
