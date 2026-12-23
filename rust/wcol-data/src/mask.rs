//! The selection mask's layout: one bit per row (`1` selected), packed little-endian into `u32`
//! words, row `i` being bit `i & 31` of word `i >> 5`, and bits past the last row zero. The
//! layout's primitives work on a caller's words; [`SelectionMask`] owns them for a batch.
//! Evaluating predicates into a mask is `wcol_predicate::mask`'s.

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

/// The first `n` of the rows `mask` selects of `rows` (all without a mask); `None` where it
/// selects no more than those.
pub fn first(mask: Option<&[u32]>, rows: usize, n: u64) -> Option<Vec<u32>> {
    if mask.map_or(rows as u64, count) <= n {
        return None;
    }
    let mut first = mask.map_or_else(|| full_mask(rows), <[u32]>::to_vec);
    let mut left = n;
    for word in &mut first {
        while u64::from(word.count_ones()) > left {
            *word &= !(1 << word.ilog2());
        }
        left -= u64::from(word.count_ones());
    }
    Some(first)
}

/// Whether `row` is selected.
#[inline]
pub fn is_set(mask: &[u32], row: usize) -> bool {
    (mask[row >> 5] >> (row & 31)) & 1 != 0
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

/// One bit per row (`1` = selected), packed little-endian into `u32` words:
/// row `i` is bit `i & 31` of word `i >> 5`. Bits past `rows` are always zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectionMask {
    rows: usize,
    all_selected: bool,
    words: Vec<u32>,
}

impl SelectionMask {
    pub fn all(rows: usize) -> Self {
        Self {
            rows,
            all_selected: true,
            words: Vec::new(),
        }
    }

    pub fn with_rows(rows: usize) -> Self {
        Self {
            rows,
            all_selected: false,
            words: vec![0u32; words_for(rows)],
        }
    }

    /// Wrap mask words built by a kernel. Extra words are dropped and tail bits cleared.
    pub fn from_words(rows: usize, mut words: Vec<u32>) -> Self {
        words.resize(words_for(rows), 0);
        clear_tail(&mut words, rows);
        Self {
            rows,
            all_selected: false,
            words,
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn all_selected(&self) -> bool {
        self.all_selected
    }

    /// Packed words, or `None` when every row is selected.
    pub fn words(&self) -> Option<&[u32]> {
        if self.all_selected {
            None
        } else {
            Some(&self.words)
        }
    }

    pub fn set_selected(&mut self, row: usize, selected: bool) {
        assert!(row < self.rows);
        if self.all_selected {
            // A full mask holds no words: selecting is a no-op, clearing gives it its words.
            if selected {
                return;
            }
            self.words = full_mask(self.rows);
            self.all_selected = false;
        }
        let word = row >> 5;
        let bit = row & 31;
        if selected {
            self.words[word] |= 1 << bit;
        } else {
            self.words[word] &= !(1 << bit);
        }
    }

    pub fn is_selected(&self, row: usize) -> bool {
        if row >= self.rows {
            return false;
        }
        self.all_selected || is_set(&self.words, row)
    }

    pub fn selected_count(&self) -> u64 {
        match self.all_selected {
            true => self.rows as u64,
            false => count(&self.words),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_mask_has_no_tail_bits() {
        assert_eq!(full_mask(33), vec![u32::MAX, 1]);
        assert_eq!(count(&full_mask(64)), 64);
    }

    #[test]
    fn first_cuts_a_mask_to_its_first_rows() {
        assert_eq!(first(None, 40, 40), None);
        assert_eq!(first(None, 40, 33), Some(vec![u32::MAX, 1]));
        let mask = [0b1011, 0, 1 << 31 | 1];
        assert_eq!(first(Some(&mask), 96, 5), None);
        assert_eq!(first(Some(&mask), 96, 4), Some(vec![0b1011, 0, 1]));
        assert_eq!(first(Some(&mask), 96, 2), Some(vec![0b11, 0, 0]));
        assert_eq!(first(Some(&mask), 96, 0), Some(vec![0, 0, 0]));
    }

    #[test]
    fn retain_row_clears_null_and_failed_rows() {
        let mut mask = full_mask(8);
        retain_row(&mut mask, 2, false);
        retain_row(&mut mask, 2, false);
        retain_row(&mut mask, 3, true);
        assert_eq!((mask[0] >> 2) & 1, 0);
        assert_eq!((mask[0] >> 3) & 1, 1);
        assert_eq!(count(&mask), 7);
    }

    #[test]
    fn from_words_clears_tail_bits() {
        let mask = SelectionMask::from_words(33, vec![u32::MAX, u32::MAX, u32::MAX]);
        assert_eq!(mask.words().unwrap().len(), 2);
        assert_eq!(mask.selected_count(), 33);
        assert!(mask.is_selected(32));
        assert!(!mask.is_selected(33));
    }

    #[test]
    fn set_and_count_match_bit_layout() {
        let mut mask = SelectionMask::with_rows(70);
        mask.set_selected(0, true);
        mask.set_selected(37, true);
        mask.set_selected(69, true);
        assert_eq!(mask.words().unwrap(), &[1, 1 << 5, 1 << 5]);
        assert_eq!(mask.selected_count(), 3);
    }

    #[test]
    fn clearing_a_row_of_a_full_mask_keeps_the_others() {
        let mut mask = SelectionMask::all(100);
        mask.set_selected(5, true);
        assert!(mask.all_selected());
        mask.set_selected(5, false);
        assert_eq!(mask.selected_count(), 99);
        assert!(!mask.is_selected(5));
        assert!(mask.is_selected(4) && mask.is_selected(99));
        assert_eq!(mask.words().unwrap()[3], (1 << 4) - 1);
    }
}
