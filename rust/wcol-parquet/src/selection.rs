//! The scanner's selection: a batch's mask, in [`wcol_data::mask`]'s layout, and the results of
//! rows read past the batch, carried over to the next.

use wcol_data::mask::{clear_tail, full_mask, retain_row, words_for};

/// Packed mask for `rows` logical rows in a batch.
pub struct Selection {
    pub rows: usize,
    pub words: Vec<u32>,
    /// Results of rows read past the last batch, which begin the next one: a column may read
    /// further than a later one reaches, and its predicates have evaluated those rows already.
    past: Vec<u32>,
    past_rows: usize,
}

impl Selection {
    pub fn all(rows: usize) -> Self {
        Self {
            rows,
            words: full_mask(rows),
            // Room for a batch's rows, so that ending one never allocates.
            past: vec![0; words_for(rows)],
            past_rows: 0,
        }
    }

    /// Begin a batch of `rows` rows, every row selected but those read past the last batch,
    /// which keep their results.
    pub fn reset(&mut self, rows: usize) {
        self.rows = rows;
        let n = words_for(rows);
        self.words.resize(n, 0);
        self.words.fill(u32::MAX);
        clear_tail(&mut self.words, rows);
        let past = std::mem::take(&mut self.past_rows);
        debug_assert!(past <= rows, "{past} rows past a batch of {rows}");
        for row in 0..past.min(rows) {
            retain_row(
                &mut self.words,
                row,
                self.past[row >> 5] >> (row & 31) & 1 == 1,
            );
        }
    }

    /// End the batch at `rows` of the rows it began with: the rest go on to the next batch,
    /// their results with them.
    pub fn end(&mut self, rows: usize) {
        let past = self.rows - rows;
        self.past.resize(words_for(past), 0);
        self.past.fill(0);
        for row in 0..past {
            let bit = self.words[(rows + row) >> 5] >> ((rows + row) & 31) & 1;
            self.past[row >> 5] |= bit << (row & 31);
        }
        self.past_rows = past;
        self.rows = rows;
        clear_tail(&mut self.words, rows);
    }

    #[inline]
    pub fn retain(&mut self, row: usize, keep: bool) {
        retain_row(&mut self.words, row, keep);
    }
}
