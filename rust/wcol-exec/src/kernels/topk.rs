//! Bounded top-k over the same row order as [`sort_rows`](super::sort::sort_rows).
//!
//! The operator keeps the best `n` rows. A bounded `n` does not use the full-sort byte budget.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::kernels::sort::{cmp_sort_presence, sort_rows, RowSortKey};
use wcol_data::mask::is_set;
use wcol_data::{
    utf8_span, Entry, EntryKind, OwnedWcolBatch, SelectionMask, WcolBatch, WcolColumn,
};
use wcol_predicate::float_key::float_key;
use wcol_predicate::{CmpOp, Literal, Predicate};

pub struct TopKOp {
    keys: Vec<RowSortKey>,
    n: usize,
    rows: Vec<OwnedWcolBatch>,
    /// No rows, in the output's columns: the answer when no row is kept. Set by the first
    /// batch.
    empty: Option<OwnedWcolBatch>,
    heap: BinaryHeap<HeapItem>,
    seq: u64,
}

impl TopKOp {
    pub fn new(keys: Vec<RowSortKey>, n: usize) -> Self {
        Self {
            keys,
            n,
            rows: Vec::new(),
            empty: None,
            heap: BinaryHeap::new(),
            seq: 0,
        }
    }

    /// The best `n` rows of `batches`, in sort order. `n == 0` is an empty batch with the
    /// input schema once any batch has been seen.
    pub fn take(
        keys: Vec<RowSortKey>,
        n: usize,
        batches: &[OwnedWcolBatch],
    ) -> Result<OwnedWcolBatch, String> {
        let mut op = Self::new(keys, n);
        for batch in batches {
            let mut col_view = Vec::new();
            let selected = batch.selection_mask().and_then(SelectionMask::words);
            op.push_batch(&batch.view_with(&mut col_view), selected)?;
        }
        op.finish()?
            .ok_or_else(|| "top-k finished before any batch".to_string())
    }
}

impl TopKOp {
    /// Offer the rows `selected` selects, mask words of `view`'s rows, or all of them without;
    /// the rows kept are copied, one at a time.
    pub fn push_batch(
        &mut self,
        view: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> Result<(), String> {
        if self.empty.is_none() {
            self.empty = Some(empty_like(view)?);
        }
        if self.n == 0 {
            return Ok(());
        }
        let key_columns = self
            .keys
            .iter()
            .map(|key| {
                view.columns
                    .iter()
                    .find(|col| col.column() == key.column)
                    .ok_or_else(|| format!("topk column {} was not decoded", key.column))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..view.row_count {
            if selected.is_none_or(|words| is_set(words, row)) {
                self.offer(view, &key_columns, row)?;
            }
        }
        Ok(())
    }

    /// Keep `row` if it is among the best `n` so far. A row is compared where it lies; only a
    /// kept row's key and cells are copied, into the key and batch of the row it evicts.
    fn offer(
        &mut self,
        view: &WcolBatch<'_>,
        key_columns: &[&WcolColumn<'_>],
        row: usize,
    ) -> Result<(), String> {
        let (slot, mut parts) = if self.rows.len() < self.n {
            self.rows.push(OwnedWcolBatch::empty());
            (self.rows.len() - 1, Vec::with_capacity(self.keys.len()))
        } else {
            let worst = self.heap.peek().expect("heap holds n rows");
            // A row tied with the worst on every key arrived after it, so it loses too.
            if cmp_row(key_columns, row, &worst.parts)? != Ordering::Less {
                return Ok(());
            }
            let HeapItem { slot, parts, .. } = self.heap.pop().expect("heap holds n rows");
            (slot, parts)
        };
        // An evicted row's batch is refilled where it lies, its columns' room kept.
        self.rows[slot].refill_from(view, &[row])?;
        for (at, (col, &key)) in key_columns.iter().zip(&self.keys).enumerate() {
            let part = cell_part(col, row)?;
            match parts.get_mut(at) {
                Some(piece) => piece.cell.set(part),
                None => parts.push(Piece {
                    cell: part.owned(),
                    key,
                }),
            }
        }
        self.heap.push(HeapItem {
            parts,
            seq: self.seq,
            slot,
        });
        self.seq += 1;
        Ok(())
    }

    /// A predicate every row it could still keep passes, once it keeps `n`: the first key at
    /// most the worst kept row's, or at least it descending. A row worse on the first key than
    /// the worst kept row is worse than every kept row whatever its other keys, and the worst
    /// only gets better, so a scan may drop the rows that fail the bound before offering them;
    /// a tie on the first key is offered, for the other keys and arrival to decide. `None`
    /// where no comparison says it: fewer than `n` kept, a first key that is NULL or not an
    /// integer, or NULLs sorting first, since a comparison drops NULLs.
    pub fn bound(&self) -> Option<Predicate> {
        if self.heap.len() < self.n {
            return None;
        }
        let first = self.heap.peek()?.parts.first()?;
        match (&first.cell, first.key) {
            (
                &Cell::Int(value),
                RowSortKey {
                    column,
                    descending,
                    nulls_first: false,
                },
            ) => Some(Predicate::Compare {
                column,
                op: if descending { CmpOp::GtEq } else { CmpOp::LtEq },
                value: Literal::Int(value),
            }),
            _ => None,
        }
    }

    /// The best rows, in sort order: none kept is an empty batch in the input's columns, and
    /// `None` if no batch came. The kept rows go into the answer: none is kept after.
    pub fn finish(&mut self) -> Result<Option<OwnedWcolBatch>, String> {
        if self.rows.is_empty() {
            return Ok(self.empty.clone());
        }
        let mut items: Vec<HeapItem> = self.heap.drain().collect();
        items.sort_by_key(|item| item.seq);
        let kept: Vec<OwnedWcolBatch> = items
            .iter()
            .map(|item| std::mem::take(&mut self.rows[item.slot]))
            .collect();
        self.rows.clear();
        sort_rows(&kept, &self.keys).map(Some)
    }
}

fn empty_like(view: &WcolBatch<'_>) -> Result<OwnedWcolBatch, String> {
    let mut out = OwnedWcolBatch::empty();
    out.set_scope(view.dict_scope);
    for col in view.columns {
        match col {
            WcolColumn::I64 { column, .. } => out.push_i64_column(*column, Vec::new(), Vec::new()),
            WcolColumn::F64 { column, .. } => out.push_f64_column(*column, Vec::new(), Vec::new()),
            WcolColumn::Utf8 { column, .. } => {
                out.push_utf8_column(*column, vec![0], Vec::new(), Vec::new())
            }
            WcolColumn::DictId {
                column, dictionary, ..
            } => match dictionary.as_entries().kind() {
                EntryKind::Int => out.push_i64_column(*column, Vec::new(), Vec::new()),
                EntryKind::Float => out.push_f64_column(*column, Vec::new(), Vec::new()),
                EntryKind::Bytes => out.push_utf8_column(*column, vec![0], Vec::new(), Vec::new()),
            },
        }
    }
    out.set_row_count(0).map_err(|err| err.to_string())?;
    Ok(out)
}

/// One cell of a sort key, where it lies: in a batch, or in a kept row's key.
#[derive(Clone, Copy)]
enum Part<'a> {
    Null,
    Int(i64),
    Float(u64),
    Bytes(&'a [u8]),
}

impl Part<'_> {
    fn owned(self) -> Cell {
        match self {
            Part::Null => Cell::Null,
            Part::Int(value) => Cell::Int(value),
            Part::Float(key) => Cell::Float(key),
            Part::Bytes(bytes) => Cell::Bytes(bytes.to_vec()),
        }
    }
}

/// A kept row's copy of one key cell.
enum Cell {
    Null,
    Int(i64),
    Float(u64),
    Bytes(Vec<u8>),
}

impl Cell {
    /// Copy `part` here: into this cell's own bytes when both are strings, so a key that
    /// replaces another reuses its room.
    fn set(&mut self, part: Part<'_>) {
        if let (Cell::Bytes(bytes), Part::Bytes(from)) = (&mut *self, part) {
            bytes.clear();
            bytes.extend_from_slice(from);
            return;
        }
        *self = part.owned();
    }

    fn part(&self) -> Part<'_> {
        match self {
            Cell::Null => Part::Null,
            Cell::Int(value) => Part::Int(*value),
            Cell::Float(key) => Part::Float(*key),
            Cell::Bytes(bytes) => Part::Bytes(bytes),
        }
    }
}

struct Piece {
    cell: Cell,
    key: RowSortKey,
}

struct HeapItem {
    parts: Vec<Piece>,
    seq: u64,
    slot: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.parts.iter().zip(&other.parts) {
            let ord = cmp_part(a.cell.part(), b.cell.part(), &a.key);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.seq.cmp(&other.seq)
    }
}

/// `row` of `key_columns` against a kept row's key, ignoring arrival.
fn cmp_row(
    key_columns: &[&WcolColumn<'_>],
    row: usize,
    kept: &[Piece],
) -> Result<Ordering, String> {
    for (col, piece) in key_columns.iter().zip(kept) {
        let ord = cmp_part(cell_part(col, row)?, piece.cell.part(), &piece.key);
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }
    Ok(Ordering::Equal)
}

fn cmp_part(a: Part<'_>, b: Part<'_>, key: &RowSortKey) -> Ordering {
    let present = |part: &Part<'_>| !matches!(part, Part::Null);
    cmp_sort_presence(
        present(&a),
        present(&b),
        key.nulls_first,
        key.descending,
        || match (a, b) {
            (Part::Int(x), Part::Int(y)) => x.cmp(&y),
            (Part::Float(x), Part::Float(y)) => x.cmp(&y),
            (Part::Bytes(x), Part::Bytes(y)) => x.cmp(y),
            _ => Ordering::Equal,
        },
    )
}

fn cell_part<'a>(col: &'a WcolColumn<'_>, row: usize) -> Result<Part<'a>, String> {
    match col {
        WcolColumn::I64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                Ok(Part::Null)
            } else {
                Ok(Part::Int(values.get(row)))
            }
        }
        WcolColumn::F64 { values, nulls, .. } => {
            if nulls[row] == 0 {
                Ok(Part::Null)
            } else {
                Ok(Part::Float(float_key(values.get(row))))
            }
        }
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => {
            if nulls[row] == 0 {
                Ok(Part::Null)
            } else {
                Ok(Part::Bytes(utf8_span(offsets, *lengths, bytes, row)))
            }
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            if nulls[row] == 0 {
                return Ok(Part::Null);
            }
            let entry = dictionary.as_entries().get(ids[row] as usize);
            Ok(match entry.ok_or("dictionary index out of range")? {
                Entry::Int(value) => Part::Int(value),
                Entry::Float(value) => Part::Float(float_key(value)),
                Entry::Bytes(bytes) => Part::Bytes(bytes),
            })
        }
    }
}

#[cfg(test)]
mod tests;
