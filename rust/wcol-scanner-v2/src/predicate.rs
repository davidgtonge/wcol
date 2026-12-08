//! Typed retain helpers composed at dispatch. Not a second compile pipeline.

use wcol_predicate::mask;
use wcol_predicate::simd;

use crate::selection::Selection;

#[inline]
pub fn retain_eq(mask: &mut Selection, row: usize, value: Option<i32>, target: i64) {
    mask.retain(row, value.is_some_and(|v| i64::from(v) == target));
}

#[inline]
pub fn retain_gt(mask: &mut Selection, row: usize, value: Option<i32>, target: i64) {
    mask.retain(row, value.is_some_and(|v| i64::from(v) > target));
}

#[inline]
pub fn retain_eq_dense(mask: &mut Selection, row: usize, value: i32, target: i64) {
    mask.retain(row, i64::from(value) == target);
}

#[inline]
pub fn retain_gt_dense(mask: &mut Selection, row: usize, value: i32, target: i64) {
    mask.retain(row, i64::from(value) > target);
}

#[inline]
pub fn retain_eq_i64(mask: &mut Selection, row: usize, value: Option<i64>, target: i64) {
    mask.retain(row, value.is_some_and(|v| v == target));
}

#[inline]
pub fn retain_gt_i64(mask: &mut Selection, row: usize, value: Option<i64>, target: i64) {
    mask.retain(row, value.is_some_and(|v| v > target));
}

#[inline]
pub fn retain_eq_i64_dense(mask: &mut Selection, row: usize, value: i64, target: i64) {
    mask.retain(row, value == target);
}

#[inline]
pub fn retain_gt_i64_dense(mask: &mut Selection, row: usize, value: i64, target: i64) {
    mask.retain(row, value > target);
}

#[inline]
pub fn and_eq_i32(mask: &mut Selection, start: usize, values: &[i32], target: i64) {
    match i32::try_from(target) {
        Ok(t) => mask::and_bits(
            &mut mask.words,
            start,
            simd::i32_eq_block(values, t),
            values.len() as u32,
        ),
        Err(_) => mask::and_values(&mut mask.words, start, values, |v| i64::from(v) == target),
    }
}

#[inline]
pub fn and_gt_i32(mask: &mut Selection, start: usize, values: &[i32], target: i64) {
    match i32::try_from(target) {
        Ok(t) => mask::and_bits(
            &mut mask.words,
            start,
            simd::i32_gt_block(values, t),
            values.len() as u32,
        ),
        Err(_) => mask::and_values(&mut mask.words, start, values, |v| i64::from(v) > target),
    }
}

/// PLAIN INT32 little-endian bytes, at most 32 values, no typed scratch.
#[inline]
pub fn and_eq_i32_plain(mask: &mut Selection, start: usize, bytes: &[u8], target: i64) {
    let n = (bytes.len() / 4) as u32;
    match i32::try_from(target) {
        Ok(t) => mask::and_bits(&mut mask.words, start, simd::i32_eq_plain(bytes, t), n),
        Err(_) => {
            for (i, chunk) in bytes.chunks_exact(4).enumerate() {
                let mut le = [0u8; 4];
                le.copy_from_slice(chunk);
                mask.retain(start + i, i64::from(i32::from_le_bytes(le)) == target);
            }
        }
    }
}

#[inline]
pub fn and_gt_i32_plain(mask: &mut Selection, start: usize, bytes: &[u8], target: i64) {
    let n = (bytes.len() / 4) as u32;
    match i32::try_from(target) {
        Ok(t) => mask::and_bits(&mut mask.words, start, simd::i32_gt_plain(bytes, t), n),
        Err(_) => {
            for (i, chunk) in bytes.chunks_exact(4).enumerate() {
                let mut le = [0u8; 4];
                le.copy_from_slice(chunk);
                mask.retain(start + i, i64::from(i32::from_le_bytes(le)) > target);
            }
        }
    }
}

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

#[inline]
pub fn and_eq_i64(mask: &mut Selection, start: usize, values: &[i64], target: i64) {
    mask::and_values(&mut mask.words, start, values, |v| v == target);
}

fn keep_row(pass: bool, negated: bool, valid: bool) -> bool {
    valid && if negated { !pass } else { pass }
}

/// Evaluate every compiled predicate on this page slice. Unfused encodings materialize
/// only these rows, then AND the result into the shared mask.
pub fn and_preds_i64(
    mask: &mut Selection,
    start: usize,
    values: &[i64],
    present: &[u8],
    preds: &[wcol_predicate::CompiledPredicate],
) {
    use wcol_predicate::CompiledPredicate::Int;
    let n = values.len();
    debug_assert_eq!(present.len(), n);
    for pred in preds {
        let Int { pred, negated } = pred else {
            continue;
        };
        let negated = *negated;
        mask::retain_range(&mut mask.words, start, start + n, |row| {
            let i = row - start;
            keep_row(pred.test(values[i]), negated, present[i] != 0)
        });
    }
}

pub fn and_preds_f64(
    mask: &mut Selection,
    start: usize,
    values: &[f64],
    present: &[u8],
    preds: &[wcol_predicate::CompiledPredicate],
) {
    use wcol_predicate::CompiledPredicate::Float;
    let n = values.len();
    debug_assert_eq!(present.len(), n);
    for pred in preds {
        let Float { pred, negated } = pred else {
            continue;
        };
        let negated = *negated;
        mask::retain_range(&mut mask.words, start, start + n, |row| {
            let i = row - start;
            keep_row(pred.test(values[i]), negated, present[i] != 0)
        });
    }
}

pub fn and_preds_bytes(
    mask: &mut Selection,
    start: usize,
    n: usize,
    offsets: &[u32],
    lengths: Option<&[u32]>,
    bytes: &[u8],
    present: &[u8],
    preds: &[wcol_predicate::CompiledPredicate],
) {
    use wcol_predicate::CompiledPredicate::Text;
    debug_assert_eq!(present.len(), n);
    for pred in preds {
        let Text(pred) = pred else {
            continue;
        };
        mask::retain_range(&mut mask.words, start, start + n, |row| {
            let i = row - start;
            present[i] != 0
                && wcol_predicate::text::test_bytes(
                    pred,
                    wcol_predicate::text::utf8_span(offsets, lengths, bytes, start + i),
                )
        });
    }
}

pub fn bytes_pass(preds: &[wcol_predicate::CompiledPredicate], slice: &[u8]) -> bool {
    use wcol_predicate::CompiledPredicate::Text;
    preds.iter().all(|pred| match pred {
        Text(pred) => wcol_predicate::text::test_bytes(pred, slice),
        _ => true,
    })
}

#[inline]
pub fn and_gt_i64(mask: &mut Selection, start: usize, values: &[i64], target: i64) {
    mask::and_values(&mut mask.words, start, values, |v| v > target);
}
