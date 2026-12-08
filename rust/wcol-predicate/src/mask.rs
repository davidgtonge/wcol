//! Packed row masks (`u32` words, bit `i & 31` of word `i >> 5`) over any batch length.

/// Words needed for `rows` rows.
#[inline]
pub fn words_for(rows: usize) -> usize {
    rows.div_ceil(32)
}

pub fn full_mask(rows: usize) -> Vec<u32> {
    let mut mask = vec![u32::MAX; words_for(rows)];
    clear_tail(&mut mask, rows);
    mask
}

pub fn clear_tail(mask: &mut [u32], rows: usize) {
    let tail = rows & 31;
    if tail != 0 {
        if let Some(last) = mask.get_mut(rows >> 5) {
            *last &= (1u32 << tail) - 1;
        }
    }
    for word in mask.iter_mut().skip(words_for(rows)) {
        *word = 0;
    }
}

pub fn count(mask: &[u32]) -> u64 {
    mask.iter().map(|w| u64::from(w.count_ones())).sum()
}

pub fn is_zero(mask: &[u32]) -> bool {
    mask.iter().all(|w| *w == 0)
}

/// Clear bits for rows whose validity byte is `0` (batch nulls are one byte per row).
pub fn and_valid_bytes(mask: &mut [u32], nulls: &[u8], rows: usize) {
    let full = rows >> 5;
    for (word_idx, word) in mask.iter_mut().enumerate().take(full) {
        if *word == 0 {
            continue;
        }
        *word &= valid_word(&nulls[word_idx << 5..(word_idx << 5) + 32]);
    }
    if rows & 31 != 0 {
        let base = full << 5;
        mask[full] &= valid_word(&nulls[base..rows]);
    }
}

/// Packed bits for a validity block of at most 32 bytes (`0` = null).
#[inline]
pub fn valid_word(nulls: &[u8]) -> u32 {
    crate::simd::valid_u8_block(nulls)
}

/// True when every validity byte in `nulls[..rows]` is set.
pub fn all_valid(nulls: &[u8], rows: usize) -> bool {
    let (full, tail) = nulls[..rows].split_at(rows & !31);
    for chunk in full.chunks_exact(32) {
        let word: &[u8; 32] = chunk.try_into().expect("chunks_exact(32)");
        if !crate::simd::all_valid_u8x32(word) {
            return false;
        }
    }
    tail.iter().all(|&v| v != 0)
}

/// Build one mask word from at most 32 values. Writes the word once.
#[inline]
pub fn filter_word<T: Copy>(values: &[T], predicate: impl Fn(T) -> bool) -> u32 {
    debug_assert!(values.len() <= 32);
    let mut bits = 0u32;
    for (i, &v) in values.iter().enumerate() {
        bits |= u32::from(predicate(v)) << i;
    }
    bits
}

/// AND `bits` onto mask word `word_idx`.
#[inline]
pub fn and_word(mask: &mut [u32], word_idx: usize, bits: u32) {
    if let Some(word) = mask.get_mut(word_idx) {
        *word &= bits;
    }
}

/// AND packed `bits` (the low `n` bits of a ≤32-row kernel) into `mask` at `start`.
///
/// A 32-row block spans at most two words.
#[inline]
pub fn and_bits(mask: &mut [u32], start: usize, bits: u32, n: u32) {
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

/// Keep or drop a single logical row. Unset bits stay unset.
#[inline]
pub fn retain_row(mask: &mut [u32], row: usize, keep: bool) {
    if !keep {
        let word = row >> 5;
        let bit = row & 31;
        if let Some(slot) = mask.get_mut(word) {
            *slot &= !(1u32 << bit);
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

/// Visit each selected row in ascending order.
#[inline]
pub fn for_each_set<F: FnMut(usize)>(mask: &[u32], mut f: F) {
    for (word_idx, &word) in mask.iter().enumerate() {
        let mut bits = word;
        let base = word_idx << 5;
        while bits != 0 {
            let bit = bits.trailing_zeros() as usize;
            f(base + bit);
            bits &= bits - 1;
        }
    }
}

/// Fill `mask` 32 rows at a time from a per-row predicate. Does not allocate.
#[inline]
pub fn build_into<T: Copy, F: Fn(T) -> bool>(mask: &mut [u32], values: &[T], rows: usize, pred: F) {
    let n = words_for(rows);
    debug_assert!(mask.len() >= n);
    debug_assert!(values.len() >= rows);
    let full = rows >> 5;
    for (word_idx, word) in mask.iter_mut().enumerate().take(full) {
        *word = filter_word(&values[word_idx << 5..(word_idx << 5) + 32], &pred);
    }
    if rows & 31 != 0 {
        let base = full << 5;
        mask[full] = filter_word(&values[base..rows], &pred);
    }
    for word in mask.iter_mut().skip(n) {
        *word = 0;
    }
}

/// Build a mask 32 rows at a time from a per-row predicate (branch-free inner loop).
#[inline]
pub fn build<T: Copy, F: Fn(T) -> bool>(values: &[T], rows: usize, pred: F) -> Vec<u32> {
    let mut mask = vec![0u32; words_for(rows)];
    build_into(&mut mask, values, rows, pred);
    mask
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_and_iterate_round_trip() {
        let values: Vec<i64> = (0..70).collect();
        let mask = build(&values, 70, |v| v % 3 == 0);
        let mut seen = Vec::new();
        for_each_set(&mask, |row| seen.push(row));
        let expected: Vec<usize> = (0..70).filter(|v| v % 3 == 0).collect();
        assert_eq!(seen, expected);
        assert_eq!(count(&mask), expected.len() as u64);
    }

    #[test]
    fn build_into_matches_build() {
        let values: Vec<i64> = (0..70).collect();
        let allocated = build(&values, 70, |v| v % 3 == 0);
        let mut reuse = vec![u32::MAX; 8];
        build_into(&mut reuse, &values, 70, |v| v % 3 == 0);
        assert_eq!(&reuse[..words_for(70)], allocated.as_slice());
        assert!(reuse[words_for(70)..].iter().all(|w| *w == 0));
    }

    #[test]
    fn valid_bytes_clear_null_rows() {
        let mut mask = full_mask(40);
        let mut nulls = vec![1u8; 40];
        nulls[3] = 0;
        nulls[35] = 0;
        and_valid_bytes(&mut mask, &nulls, 40);
        assert_eq!(count(&mask), 38);
        let mut seen = Vec::new();
        for_each_set(&mask, |row| seen.push(row));
        assert!(!seen.contains(&3) && !seen.contains(&35));
    }

    #[test]
    fn full_mask_has_no_tail_bits() {
        assert_eq!(full_mask(33), vec![u32::MAX, 1]);
        assert_eq!(count(&full_mask(64)), 64);
    }

    #[test]
    fn retain_row_clears_null_and_failed_rows() {
        let mut mask = full_mask(8);
        retain_row(&mut mask, 2, false);
        retain_row(&mut mask, 2, false);
        retain_row(&mut mask, 3, true);
        assert!(!((mask[0] >> 2) & 1 == 1));
        assert!((mask[0] >> 3) & 1 == 1);
        assert_eq!(count(&mask), 7);
    }

    #[test]
    fn retain_range_matches_retain_row() {
        for start in 0..40 {
            for n in 0..40 {
                let rows = start + n + 8;
                let mut via_range = full_mask(rows);
                let mut via_rows = full_mask(rows);
                retain_range(&mut via_range, start, start + n, |row| row % 3 != 0);
                for row in start..start + n {
                    retain_row(&mut via_rows, row, row % 3 != 0);
                }
                assert_eq!(via_range, via_rows, "start={start} n={n}");
            }
        }
        let mut sparse = full_mask(80);
        retain(&mut sparse, |row| row % 5 == 0);
        let mut expected = sparse.clone();
        retain_range(&mut sparse, 10, 50, |row| row % 2 == 0);
        for row in 10..50 {
            retain_row(&mut expected, row, row % 2 == 0);
        }
        assert_eq!(sparse, expected);
        let mut empty = full_mask(16);
        retain_range(&mut empty, 4, 4, |_| false);
        assert_eq!(count(&empty), 16);
    }

    #[test]
    fn retain_run_clears_word_ranges() {
        let mut mask = full_mask(4096);
        retain_run(&mut mask, 0, 4096, false);
        assert!(is_zero(&mask));

        let mut mask = full_mask(80);
        retain_run(&mut mask, 5, 40, false);
        let mut seen = Vec::new();
        for_each_set(&mask, |row| seen.push(row));
        let expected: Vec<usize> = (0..5).chain(45..80).collect();
        assert_eq!(seen, expected);

        let mut mask = full_mask(32);
        retain_run(&mut mask, 0, 32, false);
        assert_eq!(mask, vec![0]);

        let mut mask = full_mask(16);
        retain_run(&mut mask, 4, 0, false);
        assert_eq!(count(&mask), 16);
        retain_run(&mut mask, 4, 8, true);
        assert_eq!(count(&mask), 16);
    }

    #[test]
    fn and_values_writes_one_aligned_word() {
        let values: Vec<i32> = (0..32).collect();
        let mut mask = full_mask(32);
        and_values(&mut mask, 0, &values, |v| v % 2 == 0);
        assert_eq!(mask[0], 0x5555_5555);
        let mut tail = full_mask(8);
        and_values(&mut tail, 0, &values[..8], |v| v < 4);
        assert_eq!(tail[0] & 0xFF, 0x0F);
        assert_eq!(tail[0] >> 8, 0);
    }

    #[test]
    fn and_bits_matches_retain_row_at_every_offset() {
        for start in 0..32 {
            for n in 0..=32u32 {
                let rows = start + n as usize + 8;
                let mut via_bits = full_mask(rows);
                let mut via_rows = full_mask(rows);
                let bits = 0xA5A5_A5A5u32;
                and_bits(&mut via_bits, start, bits, n);
                for i in 0..n as usize {
                    retain_row(&mut via_rows, start + i, (bits >> i) & 1 == 1);
                }
                assert_eq!(via_bits, via_rows, "start={start} n={n}");
            }
        }
    }

    #[test]
    fn and_values_unaligned_matches_retain_row() {
        let values: Vec<i32> = (0..32).collect();
        for start in 0..32 {
            let mut via_and = full_mask(start + 32);
            let mut via_rows = full_mask(start + 32);
            and_values(&mut via_and, start, &values, |v| v % 2 == 0);
            for (i, v) in values.iter().enumerate() {
                retain_row(&mut via_rows, start + i, v % 2 == 0);
            }
            assert_eq!(via_and, via_rows, "start={start}");
        }
        for start in 0..32 {
            let mut via_and = full_mask(start + 32);
            retain(&mut via_and, |row| row % 3 == 0);
            let mut via_rows = via_and.clone();
            and_values(&mut via_and, start, &values, |v| v % 2 == 0);
            for (i, v) in values.iter().enumerate() {
                retain_row(&mut via_rows, start + i, v % 2 == 0);
            }
            assert_eq!(via_and, via_rows, "sparse start={start}");
        }
    }

    #[test]
    fn clear_range_past_mask_clears_last_word() {
        let mut mask = full_mask(64);
        retain_run(&mut mask, 10, 1000, false);
        let mut seen = Vec::new();
        for_each_set(&mask, |row| seen.push(row));
        assert_eq!(seen, (0..10).collect::<Vec<_>>());
        assert_eq!(mask[1], 0);

        let mut mask = full_mask(40);
        retain_run(&mut mask, 0, 100, false);
        assert!(is_zero(&mask));

        let mut mask = full_mask(40);
        retain_run(&mut mask, 35, 200, false);
        let mut seen = Vec::new();
        for_each_set(&mask, |row| seen.push(row));
        assert_eq!(seen, (0..35).collect::<Vec<_>>());
    }

    #[test]
    fn valid_word_and_all_valid() {
        let mut nulls = vec![1u8; 40];
        nulls[3] = 0;
        nulls[35] = 0;
        assert_eq!(valid_word(&nulls[..32]).count_ones(), 31);
        assert!(!all_valid(&nulls, 40));
        assert!(all_valid(&[1u8; 40], 40));
        assert!(all_valid(&[], 0));
        for n in 0..=32 {
            assert_eq!(
                valid_word(&nulls[..n]),
                filter_word(&nulls[..n], |v| v != 0)
            );
        }
    }

    #[test]
    fn retain_dense_word_matches_sparse() {
        let mut dense = full_mask(32);
        retain(&mut dense, |row| row % 3 != 0);
        let mut sparse = vec![0xAAAA_AAAAu32];
        retain(&mut sparse, |row| row % 3 != 0);
        let expected: u32 = (0..32)
            .filter(|row| row % 3 != 0)
            .fold(0u32, |bits, row| bits | (1u32 << row));
        assert_eq!(dense[0], expected);
        let sparse_expected: u32 = (0..32)
            .filter(|row| (0xAAAA_AAAAu32 >> row) & 1 == 1 && row % 3 != 0)
            .fold(0u32, |bits, row| bits | (1u32 << row));
        assert_eq!(sparse[0], sparse_expected);
    }
}
