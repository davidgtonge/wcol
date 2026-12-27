//! The scanner's selection: a batch's mask, in [`wcol_data::mask`]'s layout, and the results of
//! rows read past the batch, carried over to the next.

use std::ops::Range;

use wcol_data::mask::{clear_tail, full_mask, retain_row, words_for};

/// Whole words of rows the filters dropped that end a run ([`Selection::run`]). Skipping a row
/// costs about what reading it does, as a column still writes a NULL for each row it passes
/// over, so a run ends only where a gap saves more than the read and skip of a run of its own
/// cost: measured on the hits subsets, where a gap of one word made dictionary-id columns slower.
pub const GAP_WORDS: usize = 8;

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

    /// Drop every row of the batch but those `kept` names, by their index in its row group,
    /// whose row `first` is the batch's first. `kept` ascends.
    pub fn keep_only(&mut self, kept: &[u64], first: u64) {
        let end = first + self.rows as u64;
        let ours = &kept[kept.partition_point(|&r| r < first)..kept.partition_point(|&r| r < end)];
        let mut from = 0;
        for &row in ours {
            let row = (row - first) as usize;
            clear(&mut self.words, from..row);
            from = row + 1;
        }
        clear(&mut self.words, from..self.rows);
    }

    /// Drop the rows `dropped` names, as [`Self::keep_only`] keeps those it does.
    pub fn drop_all(&mut self, dropped: &[u32], first: u64) {
        let end = first + self.rows as u64;
        let from = dropped.partition_point(|&r| u64::from(r) < first);
        let ours = dropped[from..].iter().map(|&r| u64::from(r));
        for row in ours.take_while(|&r| r < end) {
            self.retain((row - first) as usize, false);
        }
    }

    #[inline]
    pub fn retain(&mut self, row: usize, keep: bool) {
        retain_row(&mut self.words, row, keep);
    }

    /// The rows of `from..to` a column filled after its batch's filters reads next, if any is
    /// selected: from the first selected row to the last before [`GAP_WORDS`] whole words of
    /// rows the filters dropped, which the column passes over. It reads through shorter gaps.
    pub fn run(&self, from: usize, to: usize) -> Option<Range<usize>> {
        let words = &self.words;
        let mut row = from;
        let first = loop {
            if row >= to {
                return None;
            }
            match words[row >> 5] >> (row & 31) {
                0 => row = (row | 31) + 1,
                bits => break row + bits.trailing_zeros() as usize,
            }
        };
        if first >= to {
            return None;
        }
        let (mut word, last_word) = (first >> 5, (to - 1) >> 5);
        for (ahead, &kept) in words[..=last_word].iter().enumerate().skip(word + 1) {
            match kept {
                0 if ahead - word == GAP_WORDS => break,
                0 => {}
                _ => word = ahead,
            }
        }
        // `first` is selected and below `end`, so the walk back stops at or after it.
        let mut end = to.min((word + 1) << 5);
        loop {
            let last = end - 1;
            match words[last >> 5] << (31 - (last & 31)) {
                0 => end = last & !31,
                bits => return Some(first..last - bits.leading_zeros() as usize + 1),
            }
        }
    }
}

/// Drop `rows`, a word at a time.
fn clear(words: &mut [u32], rows: Range<usize>) {
    let mut row = rows.start;
    while row < rows.end {
        let (bit, n) = (row & 31, (32 - (row & 31)).min(rows.end - row));
        words[row >> 5] &= !((u32::MAX >> (32 - n)) << bit);
        row += n;
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use super::{Selection, GAP_WORDS};
    use crate::testing::Rng;

    /// A selection of `rows` rows that keeps only `kept`.
    fn keeping(rows: usize, kept: &[usize]) -> Selection {
        let mut selection = Selection::all(rows);
        for row in (0..rows).filter(|r| !kept.contains(r)) {
            selection.retain(row, false);
        }
        selection
    }

    #[test]
    fn a_run_reads_from_the_first_selected_row_through_gaps_shorter_than_a_word() {
        // Words of rows 0..32, 32..64 and 64..96 each keep a row; only 96..100 keeps none.
        let selection = keeping(100, &[3, 40, 41, 70]);
        assert_eq!(selection.run(0, 100), Some(3..71));
        assert_eq!(selection.run(4, 100), Some(40..71));
        assert_eq!(selection.run(4, 41), Some(40..41));
        assert_eq!(selection.run(42, 70), None);
        assert_eq!(selection.run(42, 71), Some(70..71));
        assert_eq!(selection.run(71, 100), None);
        assert_eq!(selection.run(5, 5), None);
        let all = Selection::all(64);
        assert_eq!(all.run(0, 64), Some(0..64));
        assert_eq!(all.run(31, 33), Some(31..33));
    }

    #[test]
    fn keeping_only_some_rows_drops_the_rest_and_keeps_rows_already_dropped() {
        let mut selection = Selection::all(100);
        selection.retain(50, false);
        // The batch begins at row 1000 of its row group; rows outside it are not its own.
        selection.keep_only(&[3, 1000, 1031, 1032, 1050, 1099, 1100], 1000);
        let kept: Vec<usize> = (0..100)
            .filter(|&r| selection.words[r >> 5] >> (r & 31) & 1 == 1)
            .collect();
        assert_eq!(kept, [0, 31, 32, 99]);
        let mut none = Selection::all(70);
        none.keep_only(&[], 0);
        assert!(none.words.iter().all(|&w| w == 0));
    }

    #[test]
    fn a_run_ends_before_gap_words_the_filters_dropped() {
        // Word 0 keeps two rows; then `GAP_WORDS` words keep none, word `g + 1` keeps its first
        // row, `GAP_WORDS - 1` words keep none, and word `2g + 1` keeps its sixth.
        let g = GAP_WORDS;
        let (second, third) = (32 * (g + 1), 32 * (2 * g + 1) + 5);
        let rows = 32 * (2 * g + 3);
        let selection = keeping(rows, &[0, 31, second, third]);
        assert_eq!(selection.run(0, rows), Some(0..32));
        assert_eq!(selection.run(32, rows), Some(second..third + 1));
        assert_eq!(selection.run(32, third), Some(second..second + 1));
        assert_eq!(selection.run(32, second), None);
        assert_eq!(selection.run(1, 31), None);
    }

    /// [`Selection::run`] as it is defined, a row at a time.
    fn run_by_rows(selection: &Selection, from: usize, to: usize) -> Option<Range<usize>> {
        let kept = |&row: &usize| selection.words[row >> 5] >> (row & 31) & 1 == 1;
        let mut kept = (from..to).filter(kept);
        let first = kept.next()?;
        // Words between the last row's and the next one's keep none.
        let near = |last: usize, row: usize| (row >> 5) - (last >> 5) <= GAP_WORDS;
        let last = kept.try_fold(first, |last, row| match near(last, row) {
            true => Ok(row),
            false => Err(last),
        });
        Some(first..last.unwrap_or_else(|last| last) + 1)
    }

    #[test]
    fn runs_are_as_defined_from_and_to_anywhere_in_a_word() {
        let mut rng = Rng(31);
        let (mut runs, mut cut) = (0, [0; 2]);
        for _ in 0..20_000 {
            // Stretches of words that keep all, some or none of their rows, those that keep none
            // about as long as a gap that ends a run.
            let mut words = Vec::new();
            while words.len() < 4 * GAP_WORDS {
                match rng.below(3) {
                    0 => words.push(u32::MAX),
                    1 => words.push(rng.below(1 << 32) as u32 & rng.below(1 << 32) as u32),
                    _ => {
                        let gap = GAP_WORDS - 1 + rng.below(3) as usize;
                        words.resize(words.len() + gap, 0);
                    }
                }
            }
            let rows = 32 * words.len();
            let mut selection = Selection::all(rows);
            selection.words = words;
            // On a word's edge, or beside it, or anywhere.
            let mut place = || match rng.below(2) {
                0 => (32 * rng.below(rows as u64 / 32) as usize + rng.below(3) as usize)
                    .saturating_sub(1),
                _ => rng.below(rows as u64 + 1) as usize,
            };
            let (a, b) = (place(), place());
            let (from, to) = (a.min(b), a.max(b));
            let run = selection.run(from, to);
            let words = &selection.words;
            assert_eq!(
                run,
                run_by_rows(&selection, from, to),
                "{from}..{to} of {words:x?}"
            );
            let Some(run) = run else { continue };
            runs += 1;
            // The words that keep none before the next run, if there is one.
            if let Some(next) = selection.run(run.end, to) {
                let gap = (next.start >> 5) - ((run.end - 1) >> 5) - 1;
                assert!(gap >= GAP_WORDS, "cut at a gap of {gap}");
                cut[usize::from(gap > GAP_WORDS)] += 1;
            }
        }
        assert!(
            runs > 10_000 && cut.iter().all(|&n| n > 500),
            "{runs} runs, {cut:?} cut"
        );
    }
}
