//! Sort row batches by integer, float, string, or dictionary columns.
//!
//! Nulls sort last in both directions unless [`RowSortKey::nulls_first`]. Equal keys keep
//! input order. Floats use [`float_key`], so NaN sorts above `+inf` and `-0.0` ties with `0.0`.
//! Strings compare as bytes, which is DuckDB's default binary collation. Dictionary ids compare
//! as their resolved values, so ids from different scopes are not mixed.

use crate::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_aggregate::Fold;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{utf8_span, Entry, EntryKind, OwnedWcolBatch, WcolColumn};
use wcol_predicate::float_key::float_key;

/// The bytes the planner gives one range-sort partition to sort in memory
/// (`wcol-plan`'s `range_sort`). Spilling is out of scope.
pub const DEFAULT_SORT_BYTE_BUDGET: usize = 64 * 1024 * 1024;

/// A sort key on a row column: a plan [`SortKey`] whose target is a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowSortKey {
    pub column: u32,
    pub descending: bool,
    pub nulls_first: bool,
}

impl RowSortKey {
    /// `key` on rows. An aggregate ordinal is not a row column.
    pub fn of(key: &SortKey) -> WcolResult<Self> {
        let SortTarget::Column(column) = key.target else {
            return Err("row sort key is not a column".into());
        };
        Ok(Self {
            column,
            descending: key.descending,
            nulls_first: key.nulls_first,
        })
    }

    pub fn order(&self) -> KeyOrder {
        KeyOrder {
            descending: self.descending,
            nulls_first: self.nulls_first,
        }
    }
}

pub(crate) enum ColData {
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bytes {
        offsets: Vec<u32>,
        bytes: Vec<u8>,
    },
    /// An integer column that outgrew `i64` somewhere (see [`column_kinds`]).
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
    fn reserve(&mut self, rows: usize, text: usize) {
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
    fn row_bytes(&self) -> usize {
        1 + match &self.data {
            ColData::I64(_) => size_of::<i64>(),
            ColData::F64(_) => size_of::<f64>(),
            ColData::Wide(_) => size_of::<i128>(),
            ColData::Bytes { .. } => size_of::<u32>(),
        }
    }

    /// Fold each row's value into its place in `folds`, whether it has one first.
    fn fold(&self, folds: &mut [Fold]) {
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
    fn ordered(&self, order: &[usize]) -> WcolResult<Self> {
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

/// What a sort holds for each row besides its columns: its place in the order, and the room a
/// stable sort moves places in.
pub const SORT_ROW_BYTES: usize = 2 * size_of::<usize>();

/// What putting rows back together by id holds for each besides its columns: its place in the
/// order, and in a map of ids, which has at most 16 places for 7 rows, each an id, a row and a
/// byte.
pub const BY_ID_ROW_BYTES: usize = 3 * size_of::<(i64, usize)>();

/// Rows gathered from batches into plain columns, dictionary ids resolved. Sorts and windows
/// work on them where they lie, and they leave a batch at a time, so a row is copied as it is
/// gathered and as it leaves, and held once between ([`OwnedWcolBatch::gather_bytes`]).
pub struct GatheredRows {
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
    pub fn gather(batches: Vec<OwnedWcolBatch>) -> WcolResult<Self> {
        let kinds = column_kinds(&batches)?;
        Self::gather_as(batches, kinds)
    }

    /// [`Self::gather`] for rows a scan sent, whose text is a table's and never a SUM's: it is
    /// text whatever it spells, so some of the rows order as they do among all.
    pub fn gather_scanned(batches: Vec<OwnedWcolBatch>) -> WcolResult<Self> {
        let mut kinds = column_kinds(&batches)?;
        for (_, kind) in &mut kinds {
            if *kind == Resolved::Wide {
                *kind = Resolved::Bytes;
            }
        }
        Self::gather_as(batches, kinds)
    }

    fn gather_as(
        mut batches: Vec<OwnedWcolBatch>,
        kinds: Vec<(u32, Resolved)>,
    ) -> WcolResult<Self> {
        let rows = batches.iter().map(|batch| selected(batch).count()).sum();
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
                    push_rows(&mut gathered, &col, selected(batch))?;
                }
                batch.drop_last_column();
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
    /// span several batches. Each id must be selected in every group exactly once; other rows
    /// are dropped.
    pub fn by_id(batches: Vec<OwnedWcolBatch>, row_id: u32, ids: &[i64]) -> WcolResult<Self> {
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
            let read = Self::gather(group)?.columns;
            let order = places(&read, row_id, ids)?;
            // Every group holds the row id: it goes once, with the first.
            for col in read {
                if index == 0 || col.id != row_id {
                    columns.push(col.ordered(&order)?);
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

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The rows in the order they leave.
    pub(crate) fn order(&self) -> Vec<usize> {
        (self.order.clone()).unwrap_or_else(|| (0..self.rows).collect())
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
            col.fold(&mut folds);
        }
        Ok(folds.into_iter().map(Fold::finish).collect())
    }

    /// Order the rows by `keys`, those equal on every key as they were.
    pub fn sort(&mut self, keys: &[RowSortKey]) -> WcolResult<()> {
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
        order.sort_by(|&a, &b| cmp_rows(&self.columns, &keys, a, b));
        self.order = Some(order);
        Ok(())
    }

    /// The next rows to leave: as many as `bytes` hold, and at least one. `None` once all have.
    pub fn next_batch(&mut self, bytes: usize) -> WcolResult<Option<OwnedWcolBatch>> {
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
        let texts: Vec<&[u32]> = (self.columns.iter())
            .filter_map(|col| match &col.data {
                ColData::Bytes { offsets, .. } => Some(&offsets[..]),
                _ => None,
            })
            .collect();
        let text = |row: usize| -> usize {
            (texts.iter())
                .map(|offsets| (offsets[row + 1] - offsets[row]) as usize)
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
        let mut out = OwnedWcolBatch::empty();
        for col in &self.columns {
            match &col.data {
                // Some value outgrew `i64`, so every batch of the column is text.
                ColData::Wide(values) => push_decimal_text(&mut out, col, values, &next)?,
                _ => push_ordered(&mut out, col, &next)?,
            }
        }
        out.set_row_count(next.len())?;
        self.left += next.len();
        Ok(Some(out))
    }

    /// The rows, none of which has left, as one batch: a column is copied at a time, and let go
    /// once it is.
    pub(crate) fn into_batch(self) -> WcolResult<OwnedWcolBatch> {
        let order = self.order.unwrap_or_else(|| (0..self.rows).collect());
        let mut out = OwnedWcolBatch::empty();
        for col in self.columns {
            push_ordered(&mut out, &col, &order)?;
        }
        out.set_row_count(order.len())?;
        Ok(out)
    }
}

/// The rows of `batch` its selection keeps.
fn selected(batch: &OwnedWcolBatch) -> impl Iterator<Item = usize> + '_ {
    let mask = batch.selection_mask();
    (0..batch.row_count()).filter(move |&row| mask.is_none_or(|mask| mask.is_selected(row)))
}

/// The text of `batch`'s last column in the rows its selection keeps.
fn last_column_text(batch: &OwnedWcolBatch) -> usize {
    batch.last_column().map_or(0, |col| {
        selected(batch).map(|row| col.text(row).len()).sum()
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

/// What the batches say about one column so far.
struct ColumnEvidence {
    id: u32,
    kind: Resolved,
    saw_i64: bool,
    /// Every text value seen is a canonical integer.
    integer_text: bool,
    /// Some text value is an integer outside `i64`.
    past_i64: bool,
}

/// Each column's id and sort type across `batches`. A finalized integer `SUM` is `i64`, or
/// exact decimal text in a batch where it outgrew `i64` ([`push_wide_integer_column`]): a
/// column whose text is all canonical integers, and that is `i64` in another batch or holds
/// a value past `i64`, sorts as one wide integer column. Otherwise ORDER BY would compare
/// such sums as bytes ("9" after "10"), and a column `i64` in one reducer's rows and text
/// in another's could not be sorted at all.
fn column_kinds<'a>(
    batches: impl IntoIterator<Item = &'a OwnedWcolBatch>,
) -> WcolResult<Vec<(u32, Resolved)>> {
    let mut evidence: Vec<ColumnEvidence> = Vec::new();
    let mut view_buf = Vec::new();
    for batch in batches {
        let view = batch.view_with(&mut view_buf);
        if evidence.is_empty() {
            evidence = view
                .columns
                .iter()
                .map(|col| ColumnEvidence {
                    id: col.column(),
                    kind: resolved_data(col),
                    saw_i64: false,
                    integer_text: true,
                    past_i64: false,
                })
                .collect();
        }
        if view.columns.len() != evidence.len() {
            return Err("sort batches have different columns".into());
        }
        for (seen, col) in evidence.iter_mut().zip(view.columns) {
            if col.column() != seen.id {
                return Err("sort batches have different columns".into());
            }
            match col {
                WcolColumn::I64 { .. } => seen.saw_i64 = true,
                WcolColumn::Utf8 {
                    offsets,
                    lengths,
                    bytes,
                    nulls,
                    ..
                } if seen.integer_text => {
                    for row in 0..view.row_count {
                        if nulls[row] == 0 {
                            continue;
                        }
                        let text = utf8_span(offsets, *lengths, bytes, row);
                        match canonical_integer(text) {
                            Some(value) => seen.past_i64 |= i64::try_from(value).is_err(),
                            None => {
                                seen.integer_text = false;
                                break;
                            }
                        }
                    }
                }
                WcolColumn::DictId { .. } => seen.integer_text = false,
                _ => {}
            }
            let kind = resolved_data(col);
            if kind != seen.kind && seen.kind != Resolved::Wide {
                let integer = matches!(
                    (seen.kind, kind),
                    (Resolved::I64, Resolved::Bytes) | (Resolved::Bytes, Resolved::I64)
                );
                if !integer {
                    return Err("sort column changed type".into());
                }
                seen.kind = Resolved::Wide;
            }
        }
    }
    evidence
        .into_iter()
        .map(|seen| {
            let kind = match seen.kind {
                Resolved::Wide if !seen.integer_text => {
                    return Err("sort column changed type".into());
                }
                Resolved::Bytes if seen.integer_text && seen.past_i64 => Resolved::Wide,
                kind => kind,
            };
            Ok((seen.id, kind))
        })
        .collect()
}

/// `text` as an integer if it is one in canonical form (no sign on zero, no leading zeros):
/// the form [`push_wide_integer_column`] writes.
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

/// Append `src`'s `rows` to `col`, whose type [`column_kinds`] found for them.
fn push_rows(
    col: &mut PlainCol,
    src: &WcolColumn<'_>,
    rows: impl Iterator<Item = usize>,
) -> WcolResult<()> {
    const CHANGED: &str = "sort column changed type";
    match (&mut col.data, src) {
        (ColData::I64(to), WcolColumn::I64 { values, nulls, .. }) => {
            for row in rows {
                to.push(values.get(row));
                col.nulls.push(nulls[row]);
            }
        }
        (ColData::F64(to), WcolColumn::F64 { values, nulls, .. }) => {
            for row in rows {
                to.push(values.get(row));
                col.nulls.push(nulls[row]);
            }
        }
        (ColData::Wide(to), WcolColumn::I64 { values, nulls, .. }) => {
            for row in rows {
                to.push(i128::from(values.get(row)));
                col.nulls.push(nulls[row]);
            }
        }
        (ColData::Wide(to), WcolColumn::Utf8 { nulls, .. }) => {
            for row in rows {
                let value = match nulls[row] {
                    0 => 0,
                    _ => canonical_integer(src.text(row)).ok_or(CHANGED)?,
                };
                to.push(value);
                col.nulls.push(nulls[row]);
            }
        }
        (ColData::Bytes { .. }, WcolColumn::Utf8 { nulls, .. }) => {
            for row in rows {
                push_bytes(col, src.text(row), nulls[row])?;
            }
        }
        (
            _,
            WcolColumn::DictId {
                ids,
                nulls,
                dictionary,
                ..
            },
        ) => {
            let entries = dictionary.as_entries();
            for row in rows {
                if nulls[row] == 0 {
                    push_resolved_null(col);
                    continue;
                }
                let entry = entries.get(ids[row] as usize);
                match (&mut col.data, entry.ok_or("dictionary index out of range")?) {
                    (ColData::I64(to), Entry::Int(value)) => {
                        to.push(value);
                        col.nulls.push(1);
                    }
                    (ColData::F64(to), Entry::Float(value)) => {
                        to.push(value);
                        col.nulls.push(1);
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

pub(crate) fn push_resolved_null(col: &mut PlainCol) {
    match &mut col.data {
        ColData::I64(values) => values.push(0),
        ColData::Wide(values) => values.push(0),
        ColData::F64(values) => values.push(0.0),
        ColData::Bytes { offsets, .. } => offsets.push(*offsets.last().unwrap_or(&0)),
    }
    col.nulls.push(0);
}

/// `len` bytes of a column's text as its last offset. Text past the 4 GiB a `u32` offset
/// reaches is WCOL's limit on valid rows, refused as a reducer refuses a value too long for
/// it (`AggError::TooLong`): no invariant broke.
#[inline]
pub(crate) fn text_end(len: usize, what: &'static str) -> WcolResult<u32> {
    u32::try_from(len).map_err(|_| WcolError::new(ErrorClass::Refused, what))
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

pub(crate) fn cmp_rows(
    columns: &[PlainCol],
    keys: &[(usize, RowSortKey)],
    a: usize,
    b: usize,
) -> std::cmp::Ordering {
    for &(slot, key) in keys {
        let ord = cmp_cell(&columns[slot], a, b, key.order());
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
/// decimal text (DuckDB's HUGEINT for a SUM), never a rounded float. The coordinator sort
/// reads such text back as integers (`ops::sort`), so ORDER BY stays numeric.
pub fn push_wide_integer_column(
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

/// All of `batches`' rows sorted by `keys`, as one batch.
#[cfg(test)]
pub(crate) fn sort_rows(
    batches: &[OwnedWcolBatch],
    keys: &[RowSortKey],
) -> WcolResult<OwnedWcolBatch> {
    let mut rows = GatheredRows::gather(batches.to_vec())?;
    rows.sort(keys)?;
    Ok(rows.next_batch(usize::MAX)?.unwrap_or_default())
}

#[cfg(test)]
mod tests;
