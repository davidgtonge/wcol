//! Bounded top-k over the same row order as [`sort_rows`](super::sort::sort_rows).
//!
//! The operator keeps the best `n` rows. A bounded `n` does not use the full-sort byte budget.
//! A kept row is copied out of its dictionaries, so it keeps none alive and may come from a
//! batch whose dictionaries are lent only for its step. What kept rows hold is measured, and
//! kept only within the room its caller gives it: past that, the operator stops and says how
//! much it needs ([`Offered::Needs`]), for its caller's host to grant.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use wcol_data::mask::is_set;
use wcol_data::{
    emptied_views, utf8_span, Entry, EntryKind, OwnedWcolBatch, SelectionMask, WcolBatch,
    WcolColumn,
};
use wcol_predicate::float_key::float_key;
use wcol_predicate::{CmpOp, Literal, Predicate};

use crate::kernels::sort::{cmp_sort_presence, RowSortKey};

/// What kept rows may need at once, as a multiple of what they hold: the rows, and the one
/// sorted batch [`TopKOp::finish`] copies them into before it lets them go.
const HELD_COPIES: usize = 2;

pub struct TopKOp {
    keys: Vec<RowSortKey>,
    n: usize,
    rows: Vec<OwnedWcolBatch>,
    /// No rows, in the output's columns: the answer when no row is kept. Set by the first
    /// batch.
    empty: Option<OwnedWcolBatch>,
    heap: BinaryHeap<HeapItem>,
    seq: u64,
    /// Bytes the kept rows and their keys hold on the heap ([`slot_bytes`]).
    held: usize,
    /// Room for a batch's key columns, found again for each batch it is offered.
    key_columns: Vec<WcolColumn<'static>>,
}

/// How far offering a batch got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Offered {
    /// Every row was offered.
    All,
    /// Row `row` needs `bytes` of room to keep, past what was given: offer the same batch again
    /// from that row, with at least that much.
    Needs { bytes: usize, row: usize },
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
            held: 0,
            key_columns: Vec::new(),
        }
    }

    /// The best `n` rows of `batches`, in sort order, with no bound on their room. `n == 0`
    /// is an empty batch with the input schema once any batch has been seen.
    pub fn take(
        keys: Vec<RowSortKey>,
        n: usize,
        batches: &[OwnedWcolBatch],
    ) -> Result<OwnedWcolBatch, String> {
        let mut op = Self::new(keys, n);
        for batch in batches {
            let mut col_view = Vec::new();
            let selected = batch.selection_mask().and_then(SelectionMask::words);
            op.push_batch(&batch.view_with(&mut col_view), selected, usize::MAX, 0)?;
        }
        op.finish()?
            .ok_or_else(|| "top-k finished before any batch".to_string())
    }
}

impl TopKOp {
    /// Offer the rows `selected` selects, mask words of `view`'s rows, or all of them without,
    /// from row `from` on; the rows kept are copied, one at a time, while what they need at
    /// once, the rows and their sorted copy at the end, fits `room` bytes.
    pub fn push_batch(
        &mut self,
        view: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        room: usize,
        from: usize,
    ) -> Result<Offered, String> {
        if self.empty.is_none() {
            self.empty = Some(empty_like(view)?);
        }
        if self.n == 0 {
            return Ok(Offered::All);
        }
        let mut key_columns = emptied_views(std::mem::take(&mut self.key_columns));
        let offered = self.offer_rows(view, &mut key_columns, selected, room, from);
        self.key_columns = emptied_views(key_columns);
        offered
    }

    /// [`Self::push_batch`] with `key_columns`, its room for the batch's key columns.
    fn offer_rows<'a>(
        &mut self,
        view: &WcolBatch<'a>,
        key_columns: &mut Vec<WcolColumn<'a>>,
        selected: Option<&[u32]>,
        room: usize,
        from: usize,
    ) -> Result<Offered, String> {
        for key in &self.keys {
            let column = view
                .columns
                .iter()
                .find(|col| col.column() == key.column)
                .ok_or_else(|| format!("topk column {} was not decoded", key.column))?;
            key_columns.push(*column);
        }
        for row in from..view.row_count {
            if selected.is_none_or(|words| is_set(words, row)) {
                if let Some(bytes) = self.offer(view, key_columns, row, room)? {
                    return Ok(Offered::Needs { bytes, row });
                }
            }
        }
        Ok(Offered::All)
    }

    /// What a top-k of `n` rows on `keys` keys holds besides its kept rows: its vectors of
    /// rows and of heap items, each at most twice `n` as it grows, each row's key, and its
    /// room for a batch's key columns.
    pub fn bytes_for(n: usize, keys: usize) -> Option<usize> {
        let piece = keys.checked_mul(size_of::<Piece>())?;
        let row = size_of::<OwnedWcolBatch>() + size_of::<HeapItem>() + piece;
        let key_columns = keys.checked_mul(size_of::<WcolColumn<'static>>())?;
        n.checked_mul(2)?.checked_mul(row)?.checked_add(key_columns)
    }

    /// Keep `row` if it is among the best `n` so far and what it needs fits `room`; the
    /// room it needs if not. A row is compared where it lies; only a kept row's key and
    /// cells are copied, into the key and batch of the row it evicts.
    fn offer(
        &mut self,
        view: &WcolBatch<'_>,
        key_columns: &[WcolColumn<'_>],
        row: usize,
        room: usize,
    ) -> Result<Option<usize>, String> {
        let evicts = self.rows.len() >= self.n;
        if evicts {
            let worst = self.heap.peek().expect("heap holds n rows");
            // A row tied with the worst on every key arrived after it, so it loses too.
            if cmp_row(key_columns, row, &worst.parts)? != Ordering::Less {
                return Ok(None);
            }
        }
        let grows = OwnedWcolBatch::row_heap_bound(view, row) + key_bytes(key_columns, row)?;
        let needs = HELD_COPIES * (self.held + grows);
        if needs > room {
            return Ok(Some(needs));
        }
        let (slot, mut parts) = if evicts {
            let HeapItem { slot, parts, .. } = self.heap.pop().expect("heap holds n rows");
            (slot, parts)
        } else {
            self.rows.push(OwnedWcolBatch::empty());
            (self.rows.len() - 1, Vec::with_capacity(self.keys.len()))
        };
        let before = slot_bytes(&self.rows[slot], &parts);
        // An evicted row's batch is refilled where it lies, its columns' room kept.
        self.rows[slot].refill_resolved(view, &[row])?;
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
        self.held = self.held - before + slot_bytes(&self.rows[slot], &parts);
        self.heap.push(HeapItem {
            parts,
            seq: self.seq,
            slot,
        });
        self.seq += 1;
        Ok(None)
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
    /// `None` if no batch came. The kept rows are copied once into the answer, the heap's
    /// order being the sort's, ties in arrival order; none is kept after.
    pub fn finish(&mut self) -> Result<Option<OwnedWcolBatch>, String> {
        if self.rows.is_empty() {
            return Ok(self.empty.clone());
        }
        let items = std::mem::take(&mut self.heap).into_sorted_vec();
        let kept: Vec<&OwnedWcolBatch> = items.iter().map(|item| &self.rows[item.slot]).collect();
        let sorted = OwnedWcolBatch::concat(&kept)?;
        self.rows.clear();
        self.held = 0;
        Ok(Some(sorted))
    }
}

/// What a kept row's batch and its key's cells hold on the heap.
fn slot_bytes(row: &OwnedWcolBatch, parts: &[Piece]) -> usize {
    let cells: usize = parts
        .iter()
        .map(|piece| match &piece.cell {
            Cell::Bytes(bytes) => bytes.capacity(),
            Cell::Null | Cell::Int(_) | Cell::Float(_) => 0,
        })
        .sum();
    row.heap_bytes() + cells
}

/// The string bytes of `row`'s key cells, which a kept row copies besides its columns.
fn key_bytes(key_columns: &[WcolColumn<'_>], row: usize) -> Result<usize, String> {
    key_columns.iter().try_fold(0, |sum, col| {
        Ok(sum
            + match cell_part(col, row)? {
                Part::Bytes(bytes) => bytes.len(),
                Part::Null | Part::Int(_) | Part::Float(_) => 0,
            })
    })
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
            // Exact, as a kept row's room is counted.
            bytes.reserve_exact(from.len());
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
fn cmp_row(key_columns: &[WcolColumn<'_>], row: usize, kept: &[Piece]) -> Result<Ordering, String> {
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
