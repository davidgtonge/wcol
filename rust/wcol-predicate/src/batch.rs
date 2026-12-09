//! Evaluate compiled filters on a batch's columns.

use wcol_data::mask::is_zero;
use wcol_data::{utf8_span, DictEntries, WcolBatch, WcolColumn};

use crate::float::FloatPred;
use crate::integer::IntPred;
use crate::mask;
use crate::text::{retain_slices, test_bytes, TextPred};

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

/// Caller-owned dictionary acceptance: whether each entry of the dictionary it holds passes.
/// Holding the dictionary names it (by its buffers) and keeps those buffers alive, so another
/// dictionary allocated at the same address cannot take its table.
#[derive(Clone, Debug, Default)]
pub struct DictScratch {
    dictionary: Option<DictEntries>,
    acceptance: Vec<u8>,
}

impl Filter {
    pub fn column(&self) -> u32 {
        self.column
    }

    /// Clear the rows of `mask` whose value in `col`, this filter's column, fails.
    pub fn retain(
        &self,
        scratch: &mut DictScratch,
        col: &WcolColumn<'_>,
        mask: &mut [u32],
    ) -> Result<(), String> {
        match &self.pred {
            CompiledPredicate::Int { pred, negated } => {
                retain_int(pred, *negated, scratch, col, mask)
            }
            CompiledPredicate::Float { pred, negated } => {
                retain_float(pred, *negated, scratch, col, mask)
            }
            CompiledPredicate::Text(pred) => retain_text(pred, scratch, col, mask),
        }
    }
}

impl DictScratch {
    /// Whether `dictionary` is the one held, by its buffers.
    fn holds(&self, dictionary: &DictEntries) -> bool {
        use std::sync::Arc;
        match (&self.dictionary, dictionary) {
            (Some(DictEntries::Int(a)), DictEntries::Int(b)) => Arc::ptr_eq(a, b),
            (Some(DictEntries::Float(a)), DictEntries::Float(b)) => Arc::ptr_eq(a, b),
            (
                Some(DictEntries::Bytes { offsets, bytes }),
                DictEntries::Bytes {
                    offsets: o,
                    bytes: b,
                },
            ) => Arc::ptr_eq(offsets, o) && Arc::ptr_eq(bytes, b),
            _ => false,
        }
    }

    fn fill<T: Copy>(
        &mut self,
        dictionary: &DictEntries,
        entries: &[T],
        predicate: impl Fn(T) -> bool,
    ) -> &[u8] {
        if !self.holds(dictionary) {
            self.acceptance.resize(entries.len(), 0);
            evaluate_dictionary(entries, &mut self.acceptance, predicate);
            self.dictionary = Some(dictionary.clone());
        }
        &self.acceptance
    }

    fn lazy(&mut self, dictionary: &DictEntries, len: usize) -> &mut [u8] {
        if !self.holds(dictionary) {
            self.acceptance.clear();
            self.acceptance.resize(len, 0xFF);
            self.dictionary = Some(dictionary.clone());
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

/// AND the predicates onto `mask`, each on its column of `batch` (by catalog id). Each one
/// tests only rows that are still selected.
pub fn evaluate_conjunction(
    filters: &[Filter],
    scratch: &mut [DictScratch],
    batch: &WcolBatch<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    if scratch.len() < filters.len() {
        return Err("filter scratch shorter than filters".to_string());
    }
    for (filter, scratch) in filters.iter().zip(scratch.iter_mut()) {
        if is_zero(mask) {
            break;
        }
        let col = batch
            .columns
            .iter()
            .find(|col| col.column() == filter.column)
            .ok_or("filter column was not decoded")?;
        filter.retain(scratch, col, mask)?;
    }
    Ok(())
}

fn keep_row(pass: bool, negated: bool, valid: bool) -> bool {
    valid && if negated { !pass } else { pass }
}

fn retain_int(
    pred: &IntPred,
    negated: bool,
    scratch: &mut DictScratch,
    col: &WcolColumn<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    match *col {
        WcolColumn::I64 { values, nulls, .. } => {
            mask::retain(mask, |row| {
                keep_row(pred.test(values[row]), negated, nulls[row] != 0)
            });
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let DictEntries::Int(entries) = &dictionary.entries else {
                return Err("integer filter on a non-integer column".to_string());
            };
            let table = scratch.fill(&dictionary.entries, entries, |v| pred.test(v));
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                keep_row(table[ids[row] as usize] != 0, negated, true)
            });
        }
        WcolColumn::F64 { .. } => return Err("integer filter on float column".to_string()),
        WcolColumn::Utf8 { .. } => return Err("integer filter on string column".to_string()),
    }
    Ok(())
}

fn retain_float(
    pred: &FloatPred,
    negated: bool,
    scratch: &mut DictScratch,
    col: &WcolColumn<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    match *col {
        WcolColumn::F64 { values, nulls, .. } => {
            mask::retain(mask, |row| {
                keep_row(pred.test(values[row]), negated, nulls[row] != 0)
            });
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let DictEntries::Float(entries) = &dictionary.entries else {
                return Err("float filter on a non-float column".to_string());
            };
            let table = scratch.fill(&dictionary.entries, entries, |v| pred.test(v));
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                keep_row(table[ids[row] as usize] != 0, negated, true)
            });
        }
        WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. } => {
            return Err("float filter on a non-float column".to_string());
        }
    }
    Ok(())
}

fn retain_text(
    pred: &TextPred,
    scratch: &mut DictScratch,
    col: &WcolColumn<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    match *col {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => {
            retain_slices(pred, mask, |row| {
                (nulls[row] != 0).then(|| utf8_span(offsets, lengths, bytes, row))
            });
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let DictEntries::Bytes { offsets, bytes } = &dictionary.entries else {
                return Err("string filter on numeric column".to_string());
            };
            let table = scratch.lazy(&dictionary.entries, dictionary.entry_count());
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                let id = ids[row] as usize;
                if table[id] == 0xFF {
                    table[id] = u8::from(test_bytes(pred, utf8_span(offsets, None, bytes, id)));
                }
                table[id] != 0
            });
        }
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
            return Err("string filter on numeric column".to_string());
        }
    }
    Ok(())
}
