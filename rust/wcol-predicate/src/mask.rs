//! Predicate operations on a selection mask ([`wcol_data::mask`] has its layout): clearing
//! the rows a predicate fails, a word, a run or a range at a time.

/// Build one mask word from at most 32 values. Writes the word once.
#[inline]
pub fn filter_word<T: Copy>(values: &[T], predicate: impl Fn(T) -> bool) -> u32 {
    #[inline(always)]
    fn pack<T: Copy>(values: &[T], predicate: impl Fn(T) -> bool) -> u32 {
        let mut bits = 0u32;
        for (i, &v) in values.iter().enumerate() {
            bits |= u32::from(predicate(v)) << i;
        }
        bits
    }
    debug_assert!(values.len() <= 32);
    // A whole word's length is known as this compiles, so its loop is unrolled into lanes.
    match <&[T; 32]>::try_from(values) {
        Ok(block) => pack(block, predicate),
        Err(_) => pack(values, predicate),
    }
}

/// AND `bits` onto mask word `word_idx`. A word past the mask is a caller's row arithmetic
/// gone wrong, and would pass rows unfiltered: checked in debug builds, at no cost in release.
#[inline]
pub fn and_word(mask: &mut [u32], word_idx: usize, bits: u32) {
    debug_assert!(word_idx < mask.len(), "mask word {word_idx} past the mask");
    if let Some(word) = mask.get_mut(word_idx) {
        *word &= bits;
    }
}

/// AND packed `bits` (the low `n` bits of a ≤32-row kernel) into `mask` at `start`.
///
/// A 32-row block spans at most two words.
#[inline]
pub fn and_bits(mask: &mut [u32], start: usize, bits: u32, n: u32) {
    debug_assert!(
        n == 0 || start >> 5 < mask.len(),
        "row {start} past the mask"
    );
    if n == 0 || mask.is_empty() {
        return;
    }
    debug_assert!(n <= 32);
    let n = n.min(32);
    let bits = bits & low_ones(n);
    let word = start >> 5;
    if word >= mask.len() {
        return;
    }
    let s = (start & 31) as u32;
    let first_n = (32 - s).min(n);
    let keep = low_ones(s) | !low_ones(s + first_n);
    and_word(mask, word, (bits << s) | keep);
    if n > first_n {
        let rest = n - first_n;
        and_word(mask, word + 1, (bits >> first_n) | !low_ones(rest));
    }
}

/// AND `pred` over `values` onto bits starting at `start` (`values` is at most 32).
#[inline]
pub fn and_values<T: Copy>(mask: &mut [u32], start: usize, values: &[T], pred: impl Fn(T) -> bool) {
    let n = values.len() as u32;
    debug_assert!(n <= 32);
    and_bits(mask, start, filter_word(values, pred), n);
}

#[inline]
const fn low_ones(n: u32) -> u32 {
    match n {
        0 => 0,
        32..=u32::MAX => u32::MAX,
        n => (1u32 << n) - 1,
    }
}

/// Drop selected rows for which `keep` is false. Unset bits stay unset.
///
/// Full words use a dense 32-wide keep; sparse words walk set bits with `trailing_zeros`.
#[inline]
pub fn retain(mask: &mut [u32], mut keep: impl FnMut(usize) -> bool) {
    for (word_idx, word) in mask.iter_mut().enumerate() {
        let bits = *word;
        if bits == 0 {
            continue;
        }
        let base = word_idx << 5;
        if bits == u32::MAX {
            let mut out = 0u32;
            for bit in 0..32 {
                out |= u32::from(keep(base + bit)) << bit;
            }
            *word = out;
        } else {
            let mut rest = bits;
            while rest != 0 {
                let bit = rest.trailing_zeros() as usize;
                if !keep(base + bit) {
                    *word &= !(1u32 << bit);
                }
                rest &= rest - 1;
            }
        }
    }
}

/// Keep a contiguous run of `count` rows starting at `row` when `keep` is true; otherwise drop them.
///
/// Rejected runs clear whole mask words rather than one bit at a time.
#[inline]
pub fn retain_run(mask: &mut [u32], row: usize, count: u32, keep: bool) {
    if keep || count == 0 {
        return;
    }
    clear_range(mask, row, row.saturating_add(count as usize));
}

/// Drop selected rows in `[start, end)` for which `keep` is false. Other rows are untouched.
#[inline]
pub fn retain_range(
    mask: &mut [u32],
    start: usize,
    end: usize,
    mut keep: impl FnMut(usize) -> bool,
) {
    if start >= end || mask.is_empty() {
        return;
    }
    let end = end.min(mask.len() << 5);
    if start >= end {
        return;
    }
    let last_word = (end - 1) >> 5;
    for word_idx in (start >> 5)..=last_word.min(mask.len() - 1) {
        let bits = mask[word_idx];
        if bits == 0 {
            continue;
        }
        let base = word_idx << 5;
        let lo = start.max(base);
        let hi = end.min(base + 32);
        let mut rest = bits & (low_ones((hi - base) as u32) & !low_ones((lo - base) as u32));
        while rest != 0 {
            let bit = rest.trailing_zeros() as usize;
            if !keep(base + bit) {
                mask[word_idx] &= !(1u32 << bit);
            }
            rest &= rest - 1;
        }
    }
}

fn clear_range(mask: &mut [u32], start: usize, end: usize) {
    if start >= end || mask.is_empty() {
        return;
    }
    let start_word = start >> 5;
    if start_word >= mask.len() {
        return;
    }
    let end = end.min(mask.len() << 5);
    if start >= end {
        return;
    }
    let end_word = (end - 1) >> 5;
    let start_bit = start & 31;
    let end_bit = (end - 1) & 31;
    if start_word == end_word {
        let width = (end_bit - start_bit + 1) as u32;
        mask[start_word] &= !(low_ones(width) << start_bit);
        return;
    }
    mask[start_word] &= low_ones(start_bit as u32);
    for word in &mut mask[start_word + 1..end_word] {
        *word = 0;
    }
    if end_bit == 31 {
        mask[end_word] = 0;
    } else {
        mask[end_word] &= !low_ones((end_bit + 1) as u32);
    }
}

#[cfg(test)]
mod tests;
