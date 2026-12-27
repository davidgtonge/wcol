//! Typed retain helpers composed at dispatch. Not a second compile pipeline.

use wcol_data::IntValues;
use wcol_predicate::integer::in_range;
use wcol_predicate::{mask, IntPred, TextPred};

use crate::selection::Selection;
use crate::state::IntTest;

/// Packed dictionary ids → acceptance bytes → mask word. `ids` is at most 32.
#[inline]
pub fn and_dict_ids(mask: &mut Selection, start: usize, ids: &[u32], accept: &[u8]) {
    mask::and_values(&mut mask.words, start, ids, |id| {
        accept.get(id as usize).copied().unwrap_or(0) != 0
    });
}

/// One dictionary run: a single acceptance lookup, then a mask range.
#[inline]
pub fn and_dict_run(mask: &mut Selection, start: usize, count: u32, pass: bool) {
    if !pass {
        mask::retain_run(&mut mask.words, start, count, false);
    }
}

/// Evaluate every one of `tests` on this page slice. Unfused encodings materialize only these
/// rows, then AND the result into the shared mask.
pub fn and_int_tests(
    mask: &mut Selection,
    start: usize,
    values: IntValues<'_>,
    present: &[u8],
    tests: &[IntTest],
) {
    for IntTest { pred, negated } in tests {
        match values {
            IntValues::I64(v) => and_ints(mask, start, v, present, pred, *negated),
            IntValues::I32(v) => and_ints(mask, start, v, present, pred, *negated),
            IntValues::Bools(v) => and_ints(mask, start, v, present, pred, *negated),
        }
    }
}

/// [`and_each`] for one integer predicate. A range, as `=`, `<` and BETWEEN compile to, is
/// matched once for all the values and tested at their width, 32 rows at a time, so that its
/// test has no branch and runs in vector lanes.
fn and_ints<T: Copy + PartialOrd + Into<i64> + TryFrom<i64>>(
    mask: &mut Selection,
    start: usize,
    values: &[T],
    present: &[u8],
    pred: &IntPred,
    negated: bool,
) {
    let range = match *pred {
        IntPred::Range { lo, hi } if !negated => T::try_from(lo).ok().zip(T::try_from(hi).ok()),
        _ => None,
    };
    let Some((lo, hi)) = range else {
        return and_each(mask, start, values, present, |v| pred.test(v) != negated);
    };
    for (block, (values, present)) in values.chunks(32).zip(present.chunks(32)).enumerate() {
        let passed = mask::filter_word(values, |v| in_range(lo, hi, v));
        let valued = mask::filter_word(present, |p| p != 0);
        let n = values.len() as u32;
        mask::and_bits(&mut mask.words, start + block * 32, passed & valued, n);
    }
}

/// Keep the rows from `start` whose value of `values`, widened, passes, and that `present` says
/// are not NULL. Generic over the width, so each width's loop is its own.
fn and_each<T: Copy + Into<i64>>(
    mask: &mut Selection,
    start: usize,
    values: &[T],
    present: &[u8],
    pass: impl Fn(i64) -> bool,
) {
    debug_assert_eq!(present.len(), values.len());
    mask::retain_range(&mut mask.words, start, start + values.len(), |row| {
        let i = row - start;
        (present[i] != 0) && pass(values[i].into())
    });
}

/// Byte arrays by row, as [`wcol_data::utf8_span`] reads them: packed, row `r` being
/// `bytes[offsets[r]..offsets[r + 1]]`, or with `lengths`, `lengths[r]` bytes from `offsets[r]`.
#[derive(Clone, Copy)]
pub struct ByteValues<'a> {
    pub offsets: &'a [u32],
    pub lengths: Option<&'a [u32]>,
    pub bytes: &'a [u8],
}

/// As [`and_int_tests`], for the byte arrays of rows `start..start + present.len()` of `values`.
pub fn and_text_preds(
    mask: &mut Selection,
    start: usize,
    values: ByteValues<'_>,
    present: &[u8],
    preds: &[TextPred],
) {
    let ByteValues {
        offsets,
        lengths,
        bytes,
    } = values;
    for pred in preds {
        mask::retain_range(&mut mask.words, start, start + present.len(), |row| {
            let i = row - start;
            present[i] != 0
                && wcol_predicate::text::test_bytes(
                    pred,
                    wcol_data::utf8_span(offsets, lengths, bytes, start + i),
                )
        });
    }
}

pub fn bytes_pass(preds: &[TextPred], slice: &[u8]) -> bool {
    preds
        .iter()
        .all(|pred| wcol_predicate::text::test_bytes(pred, slice))
}
