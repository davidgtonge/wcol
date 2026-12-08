//! Evaluate compiled filters on materialized column views.

use std::sync::Arc;

use crate::float::FloatPred;
use crate::integer::IntPred;
use crate::mask;
use crate::text::{dict_entry_slice, retain_slices, test_bytes, utf8_span, TextPred};

/// One input column of a batch, by catalog id.
#[derive(Clone, Copy)]
pub enum ColView<'a> {
    I64 {
        values: &'a [i64],
        nulls: &'a [u8],
    },
    Dict {
        ids: &'a [u32],
        nulls: &'a [u8],
        entries: &'a Arc<Vec<i64>>,
    },
    DictBytes {
        ids: &'a [u32],
        nulls: &'a [u8],
        offsets: &'a Arc<Vec<u32>>,
        bytes: &'a Arc<Vec<u8>>,
    },
    Utf8 {
        offsets: &'a [u32],
        lengths: Option<&'a [u32]>,
        bytes: &'a [u8],
        nulls: &'a [u8],
    },
    F64 {
        values: &'a [f64],
        nulls: &'a [u8],
    },
    DictF64 {
        ids: &'a [u32],
        nulls: &'a [u8],
        entries: &'a Arc<Vec<f64>>,
    },
}

pub type Cols<'a> = Vec<Option<ColView<'a>>>;

/// Immutable compiled predicate on one column.
#[derive(Clone, Debug)]
pub struct Filter {
    pub column: u32,
    pub pred: CompiledPredicate,
}

/// Compiled computation, with no dictionary buffers or other execution state.
#[derive(Clone, Debug)]
pub enum CompiledPredicate {
    Int { pred: IntPred, negated: bool },
    Float { pred: FloatPred, negated: bool },
    Text(TextPred),
}

/// Caller-owned dictionary acceptance, known by its dictionary's buffer addresses. An address
/// names a dictionary only while it is alive: the executor keeps a dictionary alive for as
/// long as its scratch may be reused, or another one allocated at the same address would take
/// its cached table.
#[derive(Clone, Debug, Default)]
pub struct DictScratch {
    identity: [usize; 2],
    acceptance: Vec<u8>,
}

impl Filter {
    pub fn column(&self) -> u32 {
        self.column
    }

    pub fn retain(
        &self,
        scratch: &mut DictScratch,
        cols: &Cols<'_>,
        mask: &mut [u32],
    ) -> Result<(), String> {
        match &self.pred {
            CompiledPredicate::Int { pred, negated } => {
                retain_int(self.column, pred, *negated, scratch, cols, mask)
            }
            CompiledPredicate::Float { pred, negated } => {
                retain_float(self.column, pred, *negated, scratch, cols, mask)
            }
            CompiledPredicate::Text(pred) => retain_text(self.column, pred, scratch, cols, mask),
        }
    }
}

impl DictScratch {
    fn fill<T: Copy>(
        &mut self,
        identity: [usize; 2],
        entries: &[T],
        predicate: impl Fn(T) -> bool,
    ) -> &[u8] {
        if self.identity != identity || self.acceptance.len() != entries.len() {
            self.acceptance.resize(entries.len(), 0);
            evaluate_dictionary(entries, &mut self.acceptance, predicate);
            self.identity = identity;
        }
        &self.acceptance
    }

    fn lazy(&mut self, identity: [usize; 2], len: usize) -> &mut [u8] {
        if self.identity != identity || self.acceptance.len() != len {
            self.acceptance.clear();
            self.acceptance.resize(len, 0xFF);
            self.identity = identity;
        }
        &mut self.acceptance
    }
}

/// Fill `acceptance` from `entries`. The caller owns both buffers.
#[inline]
pub fn evaluate_dictionary<T: Copy>(
    entries: &[T],
    acceptance: &mut [u8],
    predicate: impl Fn(T) -> bool,
) {
    for (&value, pass) in entries.iter().zip(acceptance.iter_mut()) {
        *pass = u8::from(predicate(value));
    }
}

pub fn scratch_for(filters: &[Filter]) -> Vec<DictScratch> {
    vec![DictScratch::default(); filters.len()]
}

/// AND the predicates onto `mask`. Each one tests only rows that are still selected.
pub fn evaluate_conjunction(
    filters: &[Filter],
    scratch: &mut [DictScratch],
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    if scratch.len() < filters.len() {
        return Err("filter scratch shorter than filters".to_string());
    }
    for (filter, scratch) in filters.iter().zip(scratch.iter_mut()) {
        if mask::is_zero(mask) {
            break;
        }
        filter.retain(scratch, cols, mask)?;
    }
    Ok(())
}

fn keep_row(pass: bool, negated: bool, valid: bool) -> bool {
    valid && if negated { !pass } else { pass }
}

fn dict_id<T>(entries: &[T]) -> usize {
    entries.as_ptr() as usize
}

fn retain_int(
    column: u32,
    pred: &IntPred,
    negated: bool,
    scratch: &mut DictScratch,
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    let col = cols
        .get(column as usize)
        .copied()
        .flatten()
        .ok_or("filter column was not decoded")?;
    match col {
        ColView::I64 { values, nulls } => {
            mask::retain(mask, |row| {
                keep_row(pred.test(values[row]), negated, nulls[row] != 0)
            });
        }
        ColView::Dict {
            ids,
            nulls,
            entries,
        } => {
            let table = scratch.fill([dict_id(entries), 0], entries, |v| pred.test(v));
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                keep_row(table[ids[row] as usize] != 0, negated, true)
            });
        }
        ColView::F64 { .. } | ColView::DictF64 { .. } => {
            return Err("integer filter on float column".to_string());
        }
        ColView::DictBytes { .. } | ColView::Utf8 { .. } => {
            return Err("integer filter on string column".to_string());
        }
    }
    Ok(())
}

fn retain_float(
    column: u32,
    pred: &FloatPred,
    negated: bool,
    scratch: &mut DictScratch,
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    let col = cols
        .get(column as usize)
        .copied()
        .flatten()
        .ok_or("filter column was not decoded")?;
    match col {
        ColView::F64 { values, nulls } => {
            mask::retain(mask, |row| {
                keep_row(pred.test(values[row]), negated, nulls[row] != 0)
            });
        }
        ColView::DictF64 {
            ids,
            nulls,
            entries,
        } => {
            let table = scratch.fill([dict_id(entries), 0], entries, |v| pred.test(v));
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                keep_row(table[ids[row] as usize] != 0, negated, true)
            });
        }
        ColView::I64 { .. }
        | ColView::Dict { .. }
        | ColView::DictBytes { .. }
        | ColView::Utf8 { .. } => {
            return Err("float filter on a non-float column".to_string());
        }
    }
    Ok(())
}

fn retain_text(
    column: u32,
    pred: &TextPred,
    scratch: &mut DictScratch,
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    let col = cols
        .get(column as usize)
        .copied()
        .flatten()
        .ok_or("filter column was not decoded")?;
    match col {
        ColView::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
        } => {
            retain_slices(pred, mask, |row| {
                (nulls[row] != 0).then(|| utf8_span(offsets, lengths, bytes, row))
            });
        }
        ColView::DictBytes {
            ids,
            nulls,
            offsets,
            bytes,
        } => {
            let identity = [dict_id(offsets), dict_id(bytes)];
            let entry_count = offsets.len().saturating_sub(1);
            let table = scratch.lazy(identity, entry_count);
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                let id = ids[row] as usize;
                if table[id] == 0xFF {
                    table[id] = u8::from(test_bytes(pred, dict_entry_slice(offsets, bytes, id)));
                }
                table[id] != 0
            });
        }
        ColView::I64 { .. }
        | ColView::Dict { .. }
        | ColView::F64 { .. }
        | ColView::DictF64 { .. } => {
            return Err("string filter on numeric column".to_string());
        }
    }
    Ok(())
}

/// Historical name for [`Filter`].
pub type ColumnFilter = Filter;
