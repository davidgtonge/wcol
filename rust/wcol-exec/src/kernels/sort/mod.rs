//! Sort row batches by integer, float, string, or dictionary columns.
//!
//! Nulls sort last in both directions unless [`KeyOrder::nulls_first`]. Equal keys keep
//! input order. Floats use [`float_key`], so NaN sorts above `+inf` and `-0.0` ties with `0.0`.
//! Strings compare as bytes, which is DuckDB's default binary collation. Dictionary ids compare
//! as their resolved values, so ids from different scopes are not mixed.

use crate::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_aggregate::Fold;
use wcol_data::error::WcolResult;
pub(crate) use wcol_data::text_end;
use wcol_data::{Entry, EntryKind, OwnedWcolBatch, WcolColumn};

mod plain;
pub(crate) use plain::{
    cmp_cell, cmp_rows, cmp_sort_presence, order_rows, ordered, ordered_decimals, plain_col,
    push_bytes, push_resolved_null, ColData, PlainCol, Resolved, OWN_DEFAULT,
};

/// The bytes the planner gives one range-sort partition to sort in memory
/// (`wcol-plan`'s `range_sort`). Spilling is out of scope.
pub const DEFAULT_SORT_BYTE_BUDGET: usize = 64 * 1024 * 1024;

/// A sort key on a row column: a plan [`SortKey`] whose target is a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RowSortKey {
    pub(crate) column: u32,
    pub(crate) order: KeyOrder,
}

impl RowSortKey {
    /// `key` on rows. An aggregate ordinal is not a row column.
    pub(crate) fn of(key: &SortKey) -> WcolResult<Self> {
        let SortTarget::Column(column) = key.target else {
            return Err("row sort key is not a column".into());
        };
        Ok(Self {
            column,
            order: key.order,
        })
    }
}

/// What a sort holds for each row besides its columns: its place in the order, and the room a
/// stable sort moves places in.
pub const SORT_ROW_BYTES: usize = 2 * size_of::<usize>();

/// What putting rows back together by id holds for each besides its columns: its place in the
/// order, and in a map of ids, which has at most 16 places for 7 rows, each an id, a row and a
/// byte.
pub(crate) const BY_ID_ROW_BYTES: usize = 3 * size_of::<(i64, usize)>();

/// Rows gathered from batches into plain columns, dictionary ids resolved. Sorts and windows
/// work on them where they lie, and they leave a batch at a time, so a row is copied as it is
/// gathered and as it leaves, and held once between ([`OwnedWcolBatch::gather_bytes`]).
pub(crate) struct GatheredRows {
    pub(crate) columns: Vec<PlainCol>,
    rows: usize,
    /// The rows in the order they leave, once sorted: until then, as they came.
    order: Option<Vec<usize>>,
    /// How many have left.
    left: usize,
}

impl GatheredRows {
    /// The selected rows of `batches`, which share their columns, in the order they came. A
    /// column is copied at a time, and each batch lets its own go once it is.
    ///
    /// A column is of the type its batches hold, the same in each: a table's text is text
    /// whatever it spells. Those of `sums` are the plan's integer sums, which
    /// [`plain::wide_integers`] wrote: `i64`, or exact decimal text in a batch where one
    /// outgrew it. They order as integers, not as bytes ("9" after "10"), and where every one
    /// fits `i64` after all they are `i64`.
    pub(crate) fn gather(mut batches: Vec<OwnedWcolBatch>, sums: &[u32]) -> WcolResult<Self> {
        let kinds = column_kinds(&batches, sums)?;
        let rows = batches.iter().map(OwnedWcolBatch::row_count).sum();
        // From the last column, which a batch lets go without moving its others.
        let mut columns = Vec::with_capacity(kinds.len());
        for (id, kind) in kinds.into_iter().rev() {
            let mut gathered = plain_col(id, kind);
            let text = match kind {
                Resolved::Bytes => batches.iter().map(last_column_text).sum(),
                _ => 0,
            };
            gathered.reserve(rows, text);
            for batch in &mut batches {
                if let Some(col) = batch.last_column() {
                    push_rows(&mut gathered, &col, 0..batch.row_count())?;
                }
                batch.drop_last_column();
            }
            if let ColData::Wide(values) = &gathered.data {
                if let Ok(narrow) = values.iter().map(|&value| i64::try_from(value)).collect() {
                    gathered.data = ColData::I64(narrow);
                }
            }
            columns.push(gathered);
        }
        columns.reverse();
        Ok(Self {
            columns,
            rows,
            order: None,
            left: 0,
        })
    }

    /// The rows `ids` names, in that order, put back together: a late read's rows. Each batch
    /// holds the row-id column `row_id` and one column group's columns, and a group's rows may
    /// span several batches. Each id must be in every group exactly once; other rows
    /// are dropped.
    pub(crate) fn by_id(
        batches: Vec<OwnedWcolBatch>,
        row_id: u32,
        ids: &[i64],
    ) -> WcolResult<Self> {
        let mut groups: Vec<(Vec<u32>, Vec<OwnedWcolBatch>)> = Vec::new();
        for batch in batches {
            let mut views = Vec::new();
            let columns = batch.view_with(&mut views).columns;
            let columns: Vec<u32> = columns.iter().map(WcolColumn::column).collect();
            match groups.iter_mut().find(|(seen, _)| *seen == columns) {
                Some((_, group)) => group.push(batch),
                None => groups.push((columns, vec![batch])),
            }
        }
        if groups.is_empty() && !ids.is_empty() {
            return Err(format!("none of {} rows were read back", ids.len()).into());
        }
        let mut columns = Vec::new();
        for (index, (_, group)) in groups.into_iter().enumerate() {
            let read = Self::gather(group, &[])?.columns;
            let order = places(&read, row_id, ids)?;
            // Every group holds the row id: it goes once, with the first.
            for col in read {
                if index == 0 || col.id != row_id {
                    // Rows gathered hold their own texts.
                    columns.push(col.ordered(&[], &order)?);
                }
            }
        }
        Ok(Self {
            columns,
            rows: ids.len(),
            order: None,
            left: 0,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The rows in the order they leave.
    pub(crate) fn order(&self) -> Vec<usize> {
        (self.order.clone()).unwrap_or_else(|| (0..self.rows).collect())
    }

    /// Whether each column holds its own values, none another's texts ([`ColData::Picked`]).
    pub(crate) fn owns_texts(&self) -> bool {
        !(self.columns.iter()).any(|col| matches!(col.data, ColData::Picked { .. }))
    }

    /// Put the rows in `order`, which names each that goes on, their columns too: one is copied at
    /// a time and let go before the next. None is copied if the rows lie in that order. A sorted
    /// `order` says so only where no earlier step gave them one, which may have dropped some.
    pub(crate) fn arrange(&mut self, order: &[usize]) -> WcolResult<()> {
        if self.order.take().is_none() && order.is_sorted() {
            return Ok(());
        }
        for at in 0..self.columns.len() {
            self.columns[at] = self.columns[at].ordered(&self.columns, order)?;
        }
        Ok(())
    }

    /// Let only the rows `order` names go on, in that order.
    pub(crate) fn keep(&mut self, order: Vec<usize>) {
        self.rows = order.len();
        self.order = Some(order);
    }

    /// A hash of each row's values of `columns`, in the order the rows came: alike for rows a
    /// sort by them would leave as they were, NULL with NULL and floats by [`float_key`].
    pub(crate) fn hashes(&self, columns: &[u32]) -> WcolResult<Vec<u64>> {
        let mut folds = vec![Fold::START; self.rows];
        for id in columns {
            let col = (self.columns.iter())
                .find(|col| col.id == *id)
                .ok_or_else(|| format!("hashed column {id} was not decoded"))?;
            col.fold(&self.columns, &mut folds);
        }
        Ok(folds.into_iter().map(Fold::finish).collect())
    }

    /// Order the rows by `keys`, those equal on every key as they were.
    pub(crate) fn sort(&mut self, keys: &[RowSortKey]) -> WcolResult<()> {
        if keys.is_empty() {
            return Err("sort needs a key".into());
        }
        if self.is_empty() {
            return Ok(());
        }
        let keys: Vec<(usize, RowSortKey)> = keys
            .iter()
            .map(|key| {
                self.columns
                    .iter()
                    .position(|col| col.id == key.column)
                    .map(|slot| (slot, *key))
                    .ok_or_else(|| format!("sort column {} was not decoded", key.column))
            })
            .collect::<Result<_, _>>()?;
        let mut order = (self.order.take()).unwrap_or_else(|| (0..self.rows).collect());
        order_rows(&mut order, &self.columns, &keys);
        self.order = Some(order);
        Ok(())
    }

    /// The next rows to leave: as many as `bytes` hold, and at least one. `None` once all have.
    pub(crate) fn next_batch(&mut self, bytes: usize) -> WcolResult<Option<OwnedWcolBatch>> {
        self.next_batch_to(self.rows, bytes)
    }

    /// [`Self::next_batch`] of the first `end` rows in the order they leave.
    pub(crate) fn next_batch_to(
        &mut self,
        end: usize,
        bytes: usize,
    ) -> WcolResult<Option<OwnedWcolBatch>> {
        if self.left == end {
            return Ok(None);
        }
        let fixed: usize = self.columns.iter().map(PlainCol::row_bytes).sum();
        let texts: Vec<_> = self.columns.iter().filter(|col| col.is_text()).collect();
        let text = |row: usize| -> usize {
            (texts.iter())
                .map(|col| col.text(&self.columns, row).len())
                .sum()
        };
        let mut next = Vec::new();
        let mut room = bytes;
        while let Some(at) = Some(self.left + next.len()).filter(|&at| at < end) {
            let row = self.order.as_ref().map_or(at, |order| order[at]);
            let takes = fixed + text(row);
            if takes > room && !next.is_empty() {
                break;
            }
            room = room.saturating_sub(takes);
            next.push(row);
        }
        let columns = self.columns.iter().map(|col| match &col.data {
            // Some value outgrew `i64`, so every batch of the column is text.
            ColData::Wide(values) => ordered_decimals(col, values, &next),
            _ => ordered(&self.columns, col, &next),
        });
        let out = OwnedWcolBatch::of_rows(next.len(), columns.collect::<Result<_, _>>()?)?;
        self.left += next.len();
        Ok(Some(out))
    }

    /// The rows, none of which has left, as one batch: a column is copied at a time, and let go
    /// once it is.
    pub(crate) fn into_batch(mut self) -> WcolResult<OwnedWcolBatch> {
        let order = self.order.unwrap_or_else(|| (0..self.rows).collect());
        // From the last, as one may have the texts of those before it.
        let mut columns = Vec::with_capacity(self.columns.len());
        while let Some(last) = self.columns.last() {
            columns.push(ordered(&self.columns, last, &order)?);
            self.columns.pop();
        }
        columns.reverse();
        OwnedWcolBatch::of_rows(order.len(), columns)
    }
}

/// The text of `batch`'s last column.
fn last_column_text(batch: &OwnedWcolBatch) -> usize {
    batch.last_column().map_or(0, |col| {
        (0..batch.row_count()).map(|row| col.text(row).len()).sum()
    })
}

/// Where each of `ids` is in `columns`' row-id column `row_id`, which has each of its own once.
fn places(columns: &[PlainCol], row_id: u32, ids: &[i64]) -> WcolResult<Vec<usize>> {
    let Some(ColData::I64(read)) = columns
        .iter()
        .find(|col| col.id == row_id)
        .map(|col| &col.data)
    else {
        return Err(format!("read-back rows have no row id column {row_id}").into());
    };
    let mut at = std::collections::HashMap::with_capacity(read.len());
    for (row, &id) in read.iter().enumerate() {
        if at.insert(id, row).is_some() {
            return Err(format!("row {id} was read back twice").into());
        }
    }
    ids.iter()
        .map(|id| {
            at.get(id)
                .copied()
                .ok_or_else(|| format!("row {id} was not read back").into())
        })
        .collect()
}

/// Each column's id and sort type across `batches`: what every batch holds it as, or a wide
/// integer where `sums` names it ([`GatheredRows::gather`]).
fn column_kinds(batches: &[OwnedWcolBatch], sums: &[u32]) -> WcolResult<Vec<(u32, Resolved)>> {
    let mut kinds: Option<Vec<(u32, Resolved)>> = None;
    let mut view_buf = Vec::new();
    for batch in batches {
        let columns = batch.view_with(&mut view_buf).columns;
        let of_batch = columns.iter().map(|col| {
            let kind = match sums.contains(&col.column()) {
                true => Resolved::Wide,
                false => resolved_data(col),
            };
            (col.column(), kind)
        });
        let of_batch: Vec<_> = of_batch.collect();
        let ids = |kinds: &[(u32, Resolved)]| kinds.iter().map(|kind| kind.0).collect::<Vec<_>>();
        match &kinds {
            None => kinds = Some(of_batch),
            Some(seen) if ids(seen) != ids(&of_batch) => {
                return Err("sort batches have different columns".into());
            }
            Some(seen) if *seen != of_batch => return Err("sort column changed type".into()),
            Some(_) => {}
        }
    }
    Ok(kinds.unwrap_or_default())
}

/// `text` as an integer if it is one in canonical form (no sign on zero, no leading zeros):
/// the form [`plain::wide_integers`] writes.
fn canonical_integer(text: &[u8]) -> Option<i128> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let canonical = match digits {
        [b'0'] => digits.len() == text.len(),
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if !canonical {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

fn resolved_data(col: &WcolColumn<'_>) -> Resolved {
    match col {
        WcolColumn::I64 { .. } => Resolved::I64,
        WcolColumn::F64 { .. } => Resolved::F64,
        WcolColumn::Utf8 { .. } => Resolved::Bytes,
        WcolColumn::DictId { dictionary, .. } => match dictionary.as_entries().kind() {
            EntryKind::Int => Resolved::I64,
            EntryKind::Float => Resolved::F64,
            EntryKind::Bytes => Resolved::Bytes,
        },
    }
}

/// Append `src`'s `rows` to `col`, of the type [`column_kinds`] gave them.
fn push_rows(
    col: &mut PlainCol,
    src: &WcolColumn<'_>,
    rows: impl Iterator<Item = usize>,
) -> WcolResult<()> {
    const CHANGED: &str = "sort column changed type";
    match (&mut col.data, src) {
        (
            ColData::I64(to),
            WcolColumn::I64 {
                values, present, ..
            },
        ) => {
            for row in rows {
                to.push(values.get(row));
                col.present.push(present[row]);
            }
        }
        (
            ColData::F64(to),
            WcolColumn::F64 {
                values, present, ..
            },
        ) => {
            for row in rows {
                to.push(values.get(row));
                col.present.push(present[row]);
            }
        }
        (
            ColData::Wide(to),
            WcolColumn::I64 {
                values, present, ..
            },
        ) => {
            for row in rows {
                to.push(i128::from(values.get(row)));
                col.present.push(present[row]);
            }
        }
        (ColData::Wide(to), WcolColumn::Utf8 { present, .. }) => {
            for row in rows {
                let value = match present[row] {
                    0 => 0,
                    _ => canonical_integer(src.text(row)).ok_or(CHANGED)?,
                };
                to.push(value);
                col.present.push(present[row]);
            }
        }
        (ColData::Bytes { .. }, WcolColumn::Utf8 { present, .. }) => {
            for row in rows {
                push_bytes(col, src.text(row), present[row])?;
            }
        }
        (
            _,
            WcolColumn::DictId {
                ids,
                present,
                dictionary,
                ..
            },
        ) => {
            let entries = dictionary.as_entries();
            for row in rows {
                if present[row] == 0 {
                    push_resolved_null(col);
                    continue;
                }
                let entry = entries.get(ids[row] as usize);
                match (&mut col.data, entry.ok_or("dictionary index out of range")?) {
                    (ColData::I64(to), Entry::Int(value)) => {
                        to.push(value);
                        col.present.push(1);
                    }
                    (ColData::F64(to), Entry::Float(value)) => {
                        to.push(value);
                        col.present.push(1);
                    }
                    (_, Entry::Bytes(bytes)) => push_bytes(col, bytes, 1)?,
                    _ => return Err(CHANGED.into()),
                }
            }
        }
        _ => return Err(CHANGED.into()),
    }
    Ok(())
}

/// All of `batches`' rows sorted by `keys`, as one batch.
#[cfg(test)]
pub(crate) fn sort_rows(
    batches: &[OwnedWcolBatch],
    keys: &[RowSortKey],
) -> WcolResult<OwnedWcolBatch> {
    let mut rows = GatheredRows::gather(batches.to_vec(), &[])?;
    rows.sort(keys)?;
    Ok(rows.next_batch(usize::MAX)?.unwrap_or_default())
}

#[cfg(test)]
mod tests;
