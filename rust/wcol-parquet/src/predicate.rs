//! Typed retain helpers composed at dispatch. Not a second compile pipeline.

use wcol_data::IntValues;
use wcol_predicate::integer::retain_ints;
use wcol_predicate::{mask, IntPred, TextPred};

use crate::selection::Selection;

/// Packed dictionary ids → whether each is accepted → mask word. `ids` is at most 32.
#[inline]
pub fn and_dict_ids(mask: &mut Selection, start: usize, ids: &[u32], accept: &[bool]) {
    let passed = mask::accepted_word(ids, accept);
    mask::and_bits(&mut mask.words, start, passed, ids.len() as u32);
}

/// One dictionary run: a single acceptance lookup, then a mask range.
#[inline]
pub fn and_dict_run(mask: &mut Selection, start: usize, count: u32, pass: bool) {
    if !pass {
        mask::clear_range(&mut mask.words, start, start.saturating_add(count as usize));
    }
}

/// Evaluate every one of `preds` on this page slice. Unfused encodings materialize only these
/// rows, then AND the result into the shared mask.
pub fn and_int_preds(
    mask: &mut Selection,
    start: usize,
    values: IntValues<'_>,
    present: &[u8],
    preds: &[IntPred],
) {
    for pred in preds {
        retain_ints(&mut mask.words, start, values, present, pred);
    }
}

/// Byte arrays by row, as [`wcol_data::utf8_span`] reads them: packed, row `r` being
/// `bytes[offsets[r]..offsets[r + 1]]`, or with `lengths`, `lengths[r]` bytes from `offsets[r]`.
#[derive(Clone, Copy)]
pub struct ByteValues<'a> {
    pub offsets: &'a [u32],
    pub lengths: Option<&'a [u32]>,
    pub bytes: &'a [u8],
}

/// As [`and_int_preds`], for the byte arrays of rows `start..start + present.len()` of `values`.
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
