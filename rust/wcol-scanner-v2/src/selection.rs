//! Caller-owned selection bitmap. Wraps [`wcol_predicate::mask`].

pub use wcol_predicate::mask::{
    clear_tail, count, for_each_set, full_mask, is_zero, retain, retain_range, retain_row,
    retain_run, words_for,
};

/// Packed mask for `rows` logical rows in a batch.
pub struct Selection {
    pub rows: usize,
    pub words: Vec<u32>,
}

impl Selection {
    pub fn all(rows: usize) -> Self {
        Self {
            rows,
            words: full_mask(rows),
        }
    }

    pub fn reset(&mut self, rows: usize) {
        self.rows = rows;
        let n = words_for(rows);
        self.words.resize(n, 0);
        self.words.fill(u32::MAX);
        clear_tail(&mut self.words, rows);
    }

    #[inline]
    pub fn retain(&mut self, row: usize, keep: bool) {
        retain_row(&mut self.words, row, keep);
    }
}
