//! Evaluate compiled filters on a batch's columns.

use wcol_data::mask::is_zero;
use wcol_data::{
    utf8_span, DictRef, DictionaryId, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn,
};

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
    Int {
        pred: IntPred,
        negated: bool,
    },
    Float {
        pred: FloatPred,
        negated: bool,
    },
    Text(TextPred),
    /// Keeps the rows whose value is NULL, or when negated those whose value is not.
    Null {
        negated: bool,
    },
}

/// Caller-owned dictionary acceptance: whether each entry of one dictionary passes. Its table
/// holds a byte for each entry of the largest dictionary it has seen, no more: what a floor
/// counts for it.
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
            CompiledPredicate::Null { negated } => {
                let nulls = col.nulls();
                mask::retain(mask, |row| (nulls[row] == 0) != *negated);
                Ok(())
            }
        }
    }
}

impl DictScratch {
    /// Each entry's acceptance, `passes(id)`, computed once for `dictionary`.
    fn fill(&mut self, dictionary: DictRef<'_>, passes: impl Fn(usize) -> bool) -> &[u8] {
        let key = dictionary.id();
        if self.dictionary != Some(key) {
            self.empty_for(dictionary.entry_count());
            self.acceptance
                .extend((0..dictionary.entry_count()).map(|id| u8::from(passes(id))));
            self.dictionary = Some(key);
        }
        &self.acceptance
    }

    /// Empty the table, with room for `entries` and no more than it held or they take: growing
    /// by doubling would hold up to twice the largest dictionary.
    fn empty_for(&mut self, entries: usize) {
        self.acceptance.clear();
        self.acceptance.reserve_exact(entries);
    }

    /// A table for `dictionary` whose entries are unknown (`0xFF`) until a row tests them.
    fn lazy(&mut self, dictionary: DictRef<'_>) -> &mut [u8] {
        let key = dictionary.id();
        if self.dictionary != Some(key) {
            self.empty_for(dictionary.entry_count());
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

/// Clear the rows of `mask` whose value of `values`, widened to `W`, fails `test`, or that
/// `nulls` says are NULL. Generic over the width, so each width's loop is its own.
fn retain_values<T: Copy + Into<W>, W>(
    mask: &mut [u32],
    values: &[T],
    nulls: &[u8],
    negated: bool,
    test: impl Fn(W) -> bool,
) {
    mask::retain(mask, |row| {
        keep_row(test(values[row].into()), negated, nulls[row] != 0)
    });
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
            let test = |v: i64| pred.test(v);
            match values {
                IntValues::I64(v) => retain_values(mask, v, nulls, negated, test),
                IntValues::I32(v) => retain_values(mask, v, nulls, negated, test),
                IntValues::Bools(v) => {
                    let passes = [test(0), test(1)];
                    retain_values(mask, v, nulls, negated, |b: u8| passes[usize::from(b != 0)])
                }
            }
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
            let test = |v: f64| pred.test(v);
            match values {
                FloatValues::F64(v) => retain_values(mask, v, nulls, negated, test),
                FloatValues::F32(v) => retain_values(mask, v, nulls, negated, test),
            }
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
    if let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = *col
    {
        retain_slices(pred, mask, |row| {
            (nulls[row] != 0).then(|| utf8_span(offsets, lengths, bytes, row))
        });
        return Ok(());
    }
    retain_text_by(scratch, col, mask, |entry| test_bytes(pred, entry))
}

/// Clear the rows of `mask` whose text in `col` fails `test`, or is NULL: a test no
/// [`TextPred`] is, such as the executor's regular expressions. A dictionary's entries are
/// each tested once, as a row first has it, and kept in `scratch` while batches have it.
pub fn retain_text_by(
    scratch: &mut DictScratch,
    col: &WcolColumn<'_>,
    mask: &mut [u32],
    mut test: impl FnMut(&[u8]) -> bool,
) -> Result<(), String> {
    if let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = *col
    {
        mask::retain(mask, |row| {
            nulls[row] != 0 && test(utf8_span(offsets, lengths, bytes, row))
        });
        return Ok(());
    }
    let WcolColumn::DictId {
        ids,
        nulls,
        dictionary,
        ..
    } = *col
    else {
        return Err("string filter on numeric column".to_string());
    };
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
            table[id] = u8::from(test(entries.bytes(id).unwrap_or_default()));
        }
        table[id] != 0
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::{DictEntries, DictionaryValues};

    fn dictionary(scope: u32, entries: usize) -> DictionaryValues {
        let values: Vec<i64> = (0..entries as i64).collect();
        DictionaryValues {
            scope,
            column: 0,
            entries: DictEntries::int64(&values),
        }
    }

    /// A table filled for a larger dictionary than the last holds its entries, not twice the
    /// last's: a floor counts a byte for each entry of the largest dictionary.
    #[test]
    fn a_table_holds_a_byte_for_each_entry_of_the_largest_dictionary() {
        for lazy in [false, true] {
            let mut scratch = DictScratch::default();
            for (scope, entries) in [(0, 1000), (1, 1500), (2, 600), (3, 1999)] {
                let held = dictionary(scope, entries);
                let held = DictRef::Shared(&held);
                let len = match lazy {
                    false => scratch.fill(held, |id| id % 2 == 0).len(),
                    true => scratch.lazy(held).len(),
                };
                assert_eq!(len, entries);
            }
            assert_eq!(scratch.acceptance.capacity(), 1999, "lazy: {lazy}");
        }
    }
}
