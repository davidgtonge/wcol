//! Evaluate compiled filters on a batch's columns.

use wcol_data::error::WcolResult;
use wcol_data::mask::is_zero;
use wcol_data::{
    utf8_span, DictionaryId, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn,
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

    /// Clear the rows of `mask` whose value in this filter's column of `batch` fails.
    fn retain(
        &self,
        scratch: &mut DictScratch,
        batch: &WcolBatch<'_>,
        mask: &mut [u32],
    ) -> WcolResult<()> {
        match &self.pred {
            CompiledPredicate::Int { pred, negated } => {
                retain_int(pred, *negated, scratch, batch, self.column, mask)
            }
            CompiledPredicate::Float { pred, negated } => {
                retain_float(pred, *negated, scratch, batch, self.column, mask)
            }
            CompiledPredicate::Text(pred) => retain_text(pred, scratch, batch, self.column, mask),
            CompiledPredicate::Null { negated } => {
                let nulls = column_of(batch, self.column)?.nulls();
                mask::retain(mask, |row| (nulls[row] == 0) != *negated);
                Ok(())
            }
        }
    }
}

impl DictScratch {
    /// Each entry's acceptance, `passes(id)`, computed once for `dictionary`.
    fn fill(&mut self, dictionary: DictionaryId, passes: impl Fn(usize) -> bool) -> &[u8] {
        if self.dictionary != Some(dictionary) {
            self.empty_for(dictionary.entries);
            self.acceptance
                .extend((0..dictionary.entries).map(|id| u8::from(passes(id))));
            self.dictionary = Some(dictionary);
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
    fn lazy(&mut self, dictionary: DictionaryId) -> &mut [u8] {
        if self.dictionary != Some(dictionary) {
            self.empty_for(dictionary.entries);
            self.acceptance.resize(dictionary.entries, 0xFF);
            self.dictionary = Some(dictionary);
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
) -> WcolResult<()> {
    if scratch.len() < filters.len() {
        return Err("filter scratch shorter than filters".into());
    }
    for (filter, scratch) in filters.iter().zip(scratch.iter_mut()) {
        if is_zero(mask) {
            break;
        }
        filter.retain(scratch, batch, mask)?;
    }
    Ok(())
}

fn column_of<'a>(batch: &WcolBatch<'a>, column: u32) -> Result<WcolColumn<'a>, &'static str> {
    (batch.columns.iter().copied())
        .find(|col| col.column() == column)
        .ok_or("filter column was not decoded")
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
        let pass = test(values[row].into()) != negated;
        nulls[row] != 0 && pass
    });
}

/// Clear the rows of `mask` whose dictionary entry `accepted` does not hold, or that `nulls`
/// says are NULL: a NULL row's id may be any the scanner left.
fn retain_ids(mask: &mut [u32], ids: &[u32], nulls: &[u8], accepted: &[u8]) {
    mask::retain(mask, |row| {
        nulls[row] != 0 && accepted[ids[row] as usize] != 0
    });
}

fn retain_int(
    pred: &IntPred,
    negated: bool,
    scratch: &mut DictScratch,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
) -> WcolResult<()> {
    match column_of(batch, column)? {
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
                return Err("integer filter on a non-integer column".into());
            }
            let accepted = scratch.fill(batch.dictionary_id(column, dictionary), |id| {
                entries.int(id).is_some_and(|v| pred.test(v) != negated)
            });
            retain_ids(mask, ids, nulls, accepted);
        }
        WcolColumn::F64 { .. } => return Err("integer filter on float column".into()),
        WcolColumn::Utf8 { .. } => return Err("integer filter on string column".into()),
    }
    Ok(())
}

fn retain_float(
    pred: &FloatPred,
    negated: bool,
    scratch: &mut DictScratch,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
) -> WcolResult<()> {
    match column_of(batch, column)? {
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
                return Err("float filter on a non-float column".into());
            }
            let accepted = scratch.fill(batch.dictionary_id(column, dictionary), |id| {
                entries.float(id).is_some_and(|v| pred.test(v) != negated)
            });
            retain_ids(mask, ids, nulls, accepted);
        }
        WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. } => {
            return Err("float filter on a non-float column".into());
        }
    }
    Ok(())
}

fn retain_text(
    pred: &TextPred,
    scratch: &mut DictScratch,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
) -> WcolResult<()> {
    if let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = column_of(batch, column)?
    {
        retain_slices(pred, mask, |row| {
            (nulls[row] != 0).then(|| utf8_span(offsets, lengths, bytes, row))
        });
        return Ok(());
    }
    retain_text_by(scratch, batch, column, mask, |entry| {
        test_bytes(pred, entry)
    })
}

/// Clear the rows of `mask` whose text in `batch`'s column `column` fails `test`, or is NULL: a
/// test no [`TextPred`] is, such as the executor's regular expressions. A dictionary's entries
/// are each tested once, as a row first has it, and kept in `scratch` while batches have it.
pub fn retain_text_by(
    scratch: &mut DictScratch,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
    mut test: impl FnMut(&[u8]) -> bool,
) -> WcolResult<()> {
    let col = column_of(batch, column)?;
    if let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = col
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
    } = col
    else {
        return Err("string filter on numeric column".into());
    };
    let entries = dictionary.as_entries();
    if entries.kind() != EntryKind::Bytes {
        return Err("string filter on numeric column".into());
    }
    let table = scratch.lazy(batch.dictionary_id(column, dictionary));
    mask::retain(mask, |row| {
        if nulls[row] == 0 {
            return false;
        }
        let id = ids[row] as usize;
        if table[id] == 0xFF {
            table[id] = first_tested(entries.bytes(id), &mut test);
        }
        table[id] != 0
    });
    Ok(())
}

/// Whether a dictionary's `text` passes `test`. Its own function, as a row seldom comes to it:
/// inlined, it would have the loop over the rows call its body for each.
#[cold]
#[inline(never)]
fn first_tested(text: Option<&[u8]>, test: &mut impl FnMut(&[u8]) -> bool) -> u8 {
    u8::from(test(text.unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A table filled for a larger dictionary than the last holds its entries, not twice the
    /// last's: a floor counts a byte for each entry of the largest dictionary.
    #[test]
    fn a_table_holds_a_byte_for_each_entry_of_the_largest_dictionary() {
        for lazy in [false, true] {
            let mut scratch = DictScratch::default();
            for (scope, entries) in [(0, 1000), (1, 1500), (2, 600), (3, 1999)] {
                let dictionary = DictionaryId {
                    scope,
                    column: 0,
                    entries,
                };
                let len = match lazy {
                    false => scratch.fill(dictionary, |id| id % 2 == 0).len(),
                    true => scratch.lazy(dictionary).len(),
                };
                assert_eq!(len, entries);
            }
            assert_eq!(scratch.acceptance.capacity(), 1999, "lazy: {lazy}");
        }
    }
}
