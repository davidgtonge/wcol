//! Evaluate compiled filters on a batch's columns.

use wcol_data::error::WcolResult;
use wcol_data::mask::{count, is_zero};
use wcol_data::{utf8_span, DictionaryId, EntryKind, FloatValues, WcolBatch, WcolColumn};

use crate::float::FloatPred;
use crate::integer::{retain_few_ints, retain_ints, IntPred};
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
    Int(IntPred),
    Float(FloatPred),
    Text(TextPred),
    /// Keeps the rows whose value is NULL.
    Null,
    /// Keeps the rows whose value is not NULL.
    NotNull,
}

/// What a test found of each entry of one dictionary, kept while batches have it: whether the
/// entry passes (`bool`), or, tested as a row first has it, `None` until one does. A byte for
/// each entry of the largest dictionary it has seen, no more: what a floor counts for it.
#[derive(Clone, Debug)]
pub struct Tested<T> {
    dictionary: Option<DictionaryId>,
    entries: Vec<T>,
}

/// Caller-owned dictionary acceptance of one [`Filter`]: a test of numbers takes a dictionary
/// whole, and a test of texts, which costs more, only the entries that rows have.
#[derive(Clone, Debug, Default)]
pub struct DictScratch {
    numbers: Tested<bool>,
    texts: Tested<Option<bool>>,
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
            CompiledPredicate::Int(pred) => {
                retain_int(pred, &mut scratch.numbers, batch, self.column, mask)
            }
            CompiledPredicate::Float(pred) => {
                retain_float(pred, &mut scratch.numbers, batch, self.column, mask)
            }
            CompiledPredicate::Text(pred) => {
                retain_text(pred, &mut scratch.texts, batch, self.column, mask)
            }
            CompiledPredicate::Null => {
                let nulls = column_of(batch, self.column)?.nulls();
                mask::retain(mask, |row| nulls[row] == 0);
                Ok(())
            }
            CompiledPredicate::NotNull => {
                let nulls = column_of(batch, self.column)?.nulls();
                mask::retain(mask, |row| nulls[row] != 0);
                Ok(())
            }
        }
    }
}

impl<T> Default for Tested<T> {
    fn default() -> Self {
        Self {
            dictionary: None,
            entries: Vec::new(),
        }
    }
}

impl<T> Tested<T> {
    /// What was found of each entry of `dictionary`: `first`'s, one for each, if the last tested
    /// was another.
    fn of(&mut self, dictionary: DictionaryId, first: impl Iterator<Item = T>) -> &mut [T] {
        if self.dictionary != Some(dictionary) {
            self.entries.clear();
            // Growing by doubling would hold up to twice the largest dictionary.
            self.entries.reserve_exact(dictionary.entries);
            self.entries.extend(first);
            self.dictionary = Some(dictionary);
        }
        &mut self.entries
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

/// Clear the rows of `mask` whose value of `values` fails `pred`, or that `nulls` says are NULL.
/// Generic over the width, so each width's loop is its own.
fn retain_floats<T: Copy + Into<f64>>(
    mask: &mut [u32],
    values: &[T],
    nulls: &[u8],
    pred: &FloatPred,
) {
    mask::retain(mask, |row| {
        let pass = pred.test(values[row].into());
        nulls[row] != 0 && pass
    });
}

/// Whether under a quarter of the `rows` are selected, so that testing those alone beats testing
/// all of them 32 at a time. On an M-series Mac (2026-12-27), of 32 rows a range broke even at 4
/// selected by time and 9 by instructions, dictionary ids at 10 and 16: with 2 selected, 32 at a
/// time took 1.8 and 4 times as long, and with all, a quarter as long for a range. The scanner
/// does not ask: its rows are mostly all selected, and counting them costs its `=` on an id 0.1%.
fn few_left(mask: &[u32], rows: usize) -> bool {
    count(mask) < rows as u64 / 4
}

/// Clear the rows of `mask` whose dictionary entry `accepted` does not hold, or that `nulls`
/// says are NULL: a NULL row's id may be any the scanner left.
fn retain_ids(mask: &mut [u32], ids: &[u32], nulls: &[u8], accepted: &[bool]) {
    if few_left(mask, ids.len()) {
        return mask::retain(mask, |row| nulls[row] != 0 && accepted[ids[row] as usize]);
    }
    // `accepted_word` drops a row whose id is past the entries, and only a NULL's may be.
    debug_assert!(
        (ids.iter().zip(nulls)).all(|(&id, &n)| n == 0 || (id as usize) < accepted.len()),
        "a row that is not NULL has an id past its dictionary's entries"
    );
    for (block, (ids, nulls)) in ids.chunks(32).zip(nulls.chunks(32)).enumerate() {
        let valued = mask::filter_word(nulls, |n| n != 0);
        let passed = mask::accepted_word(ids, accepted) & valued;
        mask::and_bits(mask, block * 32, passed, ids.len() as u32);
    }
}

/// Not inlined, nor is [`retain_float`]: their loops over the rows are to have the registers to
/// themselves, and not what is left by callers that inline every kernel.
#[inline(never)]
fn retain_int(
    pred: &IntPred,
    tested: &mut Tested<bool>,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
) -> WcolResult<()> {
    match column_of(batch, column)? {
        WcolColumn::I64 { values, nulls, .. } => match few_left(mask, values.len()) {
            true => retain_few_ints(mask, values, nulls, pred),
            false => retain_ints(mask, 0, values, nulls, pred),
        },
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
            let passes = (0..entries.len()).map(|id| entries.int(id).is_some_and(|v| pred.test(v)));
            let accepted = tested.of(batch.dictionary_id(column, dictionary), passes);
            retain_ids(mask, ids, nulls, accepted);
        }
        WcolColumn::F64 { .. } => return Err("integer filter on float column".into()),
        WcolColumn::Utf8 { .. } => return Err("integer filter on string column".into()),
    }
    Ok(())
}

#[inline(never)]
fn retain_float(
    pred: &FloatPred,
    tested: &mut Tested<bool>,
    batch: &WcolBatch<'_>,
    column: u32,
    mask: &mut [u32],
) -> WcolResult<()> {
    match column_of(batch, column)? {
        WcolColumn::F64 { values, nulls, .. } => match values {
            FloatValues::F64(v) => retain_floats(mask, v, nulls, pred),
            FloatValues::F32(v) => retain_floats(mask, v, nulls, pred),
        },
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
            let passes =
                (0..entries.len()).map(|id| entries.float(id).is_some_and(|v| pred.test(v)));
            let accepted = tested.of(batch.dictionary_id(column, dictionary), passes);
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
    tested: &mut Tested<Option<bool>>,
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
    retain_text_by(tested, batch, column, mask, |entry| test_bytes(pred, entry))
}

/// Clear the rows of `mask` whose text in `batch`'s column `column` fails `test`, or is NULL: a
/// test no [`TextPred`] is, such as the executor's regular expressions. A dictionary's entries
/// are each tested once, as a row first has it, and kept in `tested` while batches have it.
pub fn retain_text_by(
    tested: &mut Tested<Option<bool>>,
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
    let untested = std::iter::repeat_n(None, entries.len());
    let tested = tested.of(batch.dictionary_id(column, dictionary), untested);
    mask::retain(mask, |row| {
        if nulls[row] == 0 {
            return false;
        }
        let id = ids[row] as usize;
        *tested[id].get_or_insert_with(|| first_tested(entries.bytes(id), &mut test))
    });
    Ok(())
}

/// Whether a dictionary's `text` passes `test`. Its own function, as a row seldom comes to it:
/// inlined, it would have the loop over the rows call its body for each.
#[cold]
#[inline(never)]
fn first_tested(text: Option<&[u8]>, test: &mut impl FnMut(&[u8]) -> bool) -> bool {
    test(text.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::mask::full_mask;

    /// The edge is a quarter of the rows, those of a last word that is not whole among them.
    #[test]
    fn few_are_left_below_a_quarter_of_the_rows() {
        for n in [32, 40, 100, 8192] {
            for (selected, few) in [(0, true), (n / 4 - 1, true), (n / 4, false), (n, false)] {
                let mut mask = full_mask(n);
                mask::retain(&mut mask, |row| row < selected);
                assert_eq!(few_left(&mask, n), few, "{selected} of {n}");
            }
        }
    }

    /// A table filled for a larger dictionary than the last holds its entries, not twice the
    /// last's: a floor counts a byte for each entry of the largest dictionary.
    #[test]
    fn a_table_holds_a_byte_for_each_entry_of_the_largest_dictionary() {
        let mut tested = Tested::default();
        for (scope, entries) in [(0, 1000), (1, 1500), (2, 600), (3, 1999)] {
            let dictionary = DictionaryId {
                scope,
                column: 0,
                entries,
            };
            let first = std::iter::repeat_n(None::<bool>, entries);
            assert_eq!(tested.of(dictionary, first).len(), entries);
            tested.entries[0] = Some(true);
            // Kept while batches have the dictionary.
            assert_eq!(tested.of(dictionary, std::iter::empty())[0], Some(true));
        }
        assert_eq!(tested.entries.capacity(), 1999);
        assert_eq!(size_of::<Option<bool>>(), 1);
    }
}
