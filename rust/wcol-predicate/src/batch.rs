//! Evaluate compiled filters on a batch's columns.

use wcol_data::mask::is_zero;
use wcol_data::{utf8_span, DictionaryId, DictionaryValues, EntryKind, WcolBatch, WcolColumn};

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

/// Caller-owned dictionary acceptance: whether each entry of one dictionary passes.
#[derive(Clone, Debug, Default)]
pub struct DictScratch {
    dictionary: Option<DictionaryId>,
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
    /// Each entry's acceptance, `passes(id)`, computed once for `dictionary`.
    fn fill(&mut self, dictionary: &DictionaryValues, passes: impl Fn(usize) -> bool) -> &[u8] {
        let key = dictionary.id();
        if self.dictionary != Some(key) {
            self.acceptance.clear();
            self.acceptance
                .extend((0..dictionary.entry_count()).map(|id| u8::from(passes(id))));
            self.dictionary = Some(key);
        }
        &self.acceptance
    }

    /// A table for `dictionary` whose entries are unknown (`0xFF`) until a row tests them.
    fn lazy(&mut self, dictionary: &DictionaryValues) -> &mut [u8] {
        let key = dictionary.id();
        if self.dictionary != Some(key) {
            self.acceptance.clear();
            self.acceptance.resize(dictionary.entry_count(), 0xFF);
            self.dictionary = Some(key);
        }
        &mut self.acceptance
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
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Int {
                return Err("integer filter on a non-integer column".to_string());
            }
            let table = scratch.fill(dictionary, |id| {
                entries.int(id).is_some_and(|v| pred.test(v))
            });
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
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Float {
                return Err("float filter on a non-float column".to_string());
            }
            let table = scratch.fill(dictionary, |id| {
                entries.float(id).is_some_and(|v| pred.test(v))
            });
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
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Bytes {
                return Err("string filter on numeric column".to_string());
            }
            let table = scratch.lazy(dictionary);
            mask::retain(mask, |row| {
                if nulls[row] == 0 {
                    return false;
                }
                let id = ids[row] as usize;
                if table[id] == 0xFF {
                    let entry = entries.bytes(id).unwrap_or_default();
                    table[id] = u8::from(test_bytes(pred, entry));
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
