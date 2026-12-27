//! Evaluate compiled filters on a batch's columns.

use wcol_data::error::WcolResult;
use wcol_data::mask::{count, is_zero};
use wcol_data::{utf8_span, DictionaryId, EntryKind, FloatValues, WcolBatch, WcolColumn};

use crate::float::{in_span, FloatPred};
use crate::integer::{retain_few_ints, retain_ints, IntPred};
use crate::mask;
use crate::text::{retain_slices, test_bytes, TextPred};

/// A predicate on one column, compiled for the column's type. It keeps nothing of the batches it
/// tests: a [`Conjunction`] does.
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

/// Filters that must all hold, each with what it found of its column's dictionary.
pub struct Conjunction {
    tests: Vec<Test>,
}

struct Test {
    column: u32,
    kernel: Kernel,
}

/// A [`CompiledPredicate`] with the entries it has tested: a test of numbers takes a dictionary
/// whole, and a test of texts, which costs more, only the entries that rows have.
enum Kernel {
    Int(IntPred, Tested<bool>),
    Float(FloatPred, Tested<bool>),
    Text(TextPred, Tested<Option<bool>>),
    Null,
    NotNull,
}

/// What a [`Conjunction`] holds of each filter at its most, besides a list's values and the
/// dictionary's entries: the filter, and the test made of it.
pub const FILTER_BYTES: usize = size_of::<Filter>() + size_of::<Test>();

/// What a test found of each entry of one dictionary, kept while batches have it: whether the
/// entry passes (`bool`), or, tested as a row first has it, `None` until one does. A byte for
/// each entry of the largest dictionary it has seen, no more: what a floor counts for it.
#[derive(Debug)]
pub struct Tested<T> {
    dictionary: Option<DictionaryId>,
    entries: Vec<T>,
}

impl Conjunction {
    pub fn new(filters: Vec<Filter>) -> Self {
        let tests = filters.into_iter().map(|Filter { column, pred }| {
            let kernel = match pred {
                CompiledPredicate::Int(pred) => Kernel::Int(pred, Tested::default()),
                CompiledPredicate::Float(pred) => Kernel::Float(pred, Tested::default()),
                CompiledPredicate::Text(pred) => Kernel::Text(pred, Tested::default()),
                CompiledPredicate::Null => Kernel::Null,
                CompiledPredicate::NotNull => Kernel::NotNull,
            };
            Test { column, kernel }
        });
        Self {
            tests: tests.collect(),
        }
    }

    /// Clear the rows of `mask` that a filter does not hold on, each on its column of `batch` (by
    /// catalog id). Each one tests only rows that are still selected.
    pub fn retain(&mut self, batch: &WcolBatch<'_>, mask: &mut [u32]) -> WcolResult<()> {
        for test in &mut self.tests {
            if is_zero(mask) {
                break;
            }
            test.retain(batch, mask)?;
        }
        Ok(())
    }
}

impl Test {
    fn retain(&mut self, batch: &WcolBatch<'_>, mask: &mut [u32]) -> WcolResult<()> {
        let column = self.column;
        match &mut self.kernel {
            Kernel::Int(pred, tested) => retain_int(pred, tested, batch, column, mask),
            Kernel::Float(pred, tested) => retain_float(pred, tested, batch, column, mask),
            Kernel::Text(pred, tested) => retain_text(pred, tested, batch, column, mask),
            Kernel::Null => {
                let present = column_of(batch, column)?.present();
                mask::retain(mask, |row| present[row] == 0);
                Ok(())
            }
            Kernel::NotNull => {
                let present = column_of(batch, column)?.present();
                mask::retain(mask, |row| present[row] != 0);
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

fn column_of<'a>(batch: &WcolBatch<'a>, column: u32) -> Result<WcolColumn<'a>, &'static str> {
    (batch.columns.iter().copied())
        .find(|col| col.column() == column)
        .ok_or("filter column was not decoded")
}

/// A filter is compiled for its column's type in the catalog, which every batch's column has: one
/// that has not is a broken invariant, as a bare message is classed.
const OTHER_TYPE: &str = "a filter's column is not of the type the catalog gives it";

/// Clear the rows of `mask` whose value of `values` fails `pred`, or that `present` says are NULL.
/// Generic over the width, so each width's loop is its own. A range or a `<>` is tested 32 rows
/// at a time unless few are left, as an integer's is.
fn retain_floats<T: Copy + Into<f64>>(
    mask: &mut [u32],
    values: &[T],
    present: &[u8],
    pred: &FloatPred,
) {
    let range = match *pred {
        FloatPred::Range { lo, hi, nan } => Some((lo, hi, nan, true)),
        FloatPred::NotEq(x) => Some((x, x, false, false)),
        FloatPred::Never | FloatPred::In { .. } => None,
    };
    match range {
        Some((lo, hi, nan, within)) if !few_left(mask, values.len()) => {
            let test = |v: T| in_span(lo, hi, nan, v.into());
            mask::retain_each(mask, 0, values, present, within, test);
        }
        _ => mask::retain(mask, |row| {
            present[row] != 0 && pred.test(values[row].into())
        }),
    }
}

/// Whether under a quarter of the `rows` are selected, so that testing those alone beats testing
/// all of them 32 at a time. On an M-series Mac (2026-12-27), of 32 rows a range broke even at 4
/// selected by time and 9 by instructions, dictionary ids at 10 and 16: with 2 selected, 32 at a
/// time took 1.8 and 4 times as long, and with all, a quarter as long for a range. The scanner
/// does not ask: its rows are mostly all selected, and counting them costs its `=` on an id 0.1%.
fn few_left(mask: &[u32], rows: usize) -> bool {
    count(mask) < rows as u64 / 4
}

/// Clear the rows of `mask` whose dictionary entry `accepted` does not hold, or that `present`
/// says are NULL: a NULL row's id may be any the scanner left.
fn retain_ids(mask: &mut [u32], ids: &[u32], present: &[u8], accepted: &[bool]) {
    if few_left(mask, ids.len()) {
        return mask::retain(mask, |row| present[row] != 0 && accepted[ids[row] as usize]);
    }
    // `accepts` drops a row whose id is past the entries, and only a NULL's may be.
    debug_assert!(
        (ids.iter().zip(present)).all(|(&id, &n)| n == 0 || (id as usize) < accepted.len()),
        "a row that is not NULL has an id past its dictionary's entries"
    );
    mask::retain_each(mask, 0, ids, present, true, |id| {
        mask::accepts(accepted, id)
    });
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
        WcolColumn::I64 {
            values, present, ..
        } => match few_left(mask, values.len()) {
            true => retain_few_ints(mask, values, present, pred),
            false => retain_ints(mask, 0, values, present, pred),
        },
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Int {
                return Err(OTHER_TYPE.into());
            }
            let passes = (0..entries.len()).map(|id| entries.int(id).is_some_and(|v| pred.test(v)));
            let accepted = tested.of(batch.dictionary_id(column, dictionary), passes);
            retain_ids(mask, ids, present, accepted);
        }
        WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. } => return Err(OTHER_TYPE.into()),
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
        WcolColumn::F64 {
            values, present, ..
        } => match values {
            FloatValues::F64(v) => retain_floats(mask, v, present, pred),
            FloatValues::F32(v) => retain_floats(mask, v, present, pred),
        },
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            if entries.kind() != EntryKind::Float {
                return Err(OTHER_TYPE.into());
            }
            let passes =
                (0..entries.len()).map(|id| entries.float(id).is_some_and(|v| pred.test(v)));
            let accepted = tested.of(batch.dictionary_id(column, dictionary), passes);
            retain_ids(mask, ids, present, accepted);
        }
        WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. } => return Err(OTHER_TYPE.into()),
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
        present,
        ..
    } = column_of(batch, column)?
    {
        retain_slices(pred, mask, |row| {
            (present[row] != 0).then(|| utf8_span(offsets, lengths, bytes, row))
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
        present,
        ..
    } = col
    {
        mask::retain(mask, |row| {
            present[row] != 0 && test(utf8_span(offsets, lengths, bytes, row))
        });
        return Ok(());
    }
    let WcolColumn::DictId {
        ids,
        present,
        dictionary,
        ..
    } = col
    else {
        return Err(OTHER_TYPE.into());
    };
    let entries = dictionary.as_entries();
    if entries.kind() != EntryKind::Bytes {
        return Err(OTHER_TYPE.into());
    }
    let untested = std::iter::repeat_n(None, entries.len());
    let tested = tested.of(batch.dictionary_id(column, dictionary), untested);
    mask::retain(mask, |row| {
        if present[row] == 0 {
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
