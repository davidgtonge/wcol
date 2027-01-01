//! Rows numbered from 0, found by a word each: every bucket of words chains its rows. Most rows
//! looked up have no row of their word, or one, so a lookup is a batch's: first where each word's
//! chain starts, which reads one place a word and drops most words of no row, then the walks.

/// The most rows that [`Chains`] number: past a number's bits, a head has one left at least.
pub(super) const MOST_ROWS: usize = i32::MAX as usize;

/// What [`Chains`] hold a row by, at most:
/// its link to the row before it, and up to two heads.
pub(super) const ROW_BYTES: usize = 3 * size_of::<u32>();

pub(super) struct Chains {
    /// Each bucket's last row in the low `row_bits` bits, and in those above a filter of its
    /// words: each sets the one of them that [`Self::place`] gives it.
    heads: Vec<u32>,
    /// The row before each in its bucket.
    before: Vec<u32>,
    row_bits: u32,
}

/// What [`Starts`] hold for a word looked up.
pub(super) const START_BYTES: usize = 2 * size_of::<u32>();

/// Words looked up that may have rows, by their places among those asked, and the last row of each
/// one's chain.
#[derive(Default)]
pub(super) struct Starts {
    pub(super) places: Vec<u32>,
    pub(super) rows: Vec<u32>,
}

impl Chains {
    /// The rows of `words`, those not `present` in no chain: [`MOST_ROWS`] at most.
    pub(super) fn new(words: &[u64], present: &[bool]) -> Self {
        let row_bits = u32::BITS - (words.len() as u32).leading_zeros();
        let none = no_row(row_bits);
        let mut chains = Self {
            heads: vec![none; words.len().next_power_of_two()],
            before: vec![none; words.len()],
            row_bits,
        };
        for (row, (&word, &present)) in words.iter().zip(present).enumerate() {
            if present {
                let (bucket, bit) = chains.place(word);
                let head = &mut chains.heads[bucket];
                chains.before[row] = *head & none;
                *head = *head & !none | bit | row as u32;
            }
        }
        chains
    }

    /// Where the chains of `words` start, those `present`.
    pub(super) fn starts(&self, words: &[u64], present: &[bool]) -> Starts {
        let mut starts = Starts {
            places: vec![0; words.len()],
            rows: vec![0; words.len()],
        };
        let none = no_row(self.row_bits);
        let mut kept = 0;
        // Every word is written and the next put over it unless it is kept: whether it is, a
        // branch would seldom guess.
        for (place, (&word, &present)) in words.iter().zip(present).enumerate() {
            let (bucket, bit) = self.place(word);
            let head = self.heads[bucket];
            starts.places[kept] = place as u32;
            starts.rows[kept] = head & none;
            kept += usize::from(present & (head & bit != 0));
        }
        starts.places.truncate(kept);
        starts.rows.truncate(kept);
        starts
    }

    /// The row before `row` in its chain.
    #[inline]
    pub(super) fn before(&self, row: u32) -> Option<u32> {
        let before = self.before[row as usize];
        (before != no_row(self.row_bits)).then_some(before)
    }

    /// The bucket of `word` and its bit of the bucket's filter.
    #[inline]
    fn place(&self, word: u64) -> (usize, u32) {
        // A product's high bits are of all of the word's: the highest are the bucket's, turned
        // round to the bottom, and the next the filter's.
        let mixed = word
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(self.heads.len().trailing_zeros());
        let filter_bits = u64::from(u32::BITS - self.row_bits);
        let bit = ((mixed >> 32) * filter_bits) >> 32;
        (
            mixed as usize & (self.heads.len() - 1),
            1 << (self.row_bits + bit as u32),
        )
    }
}

/// What stands for no row in `row_bits` bits: one past the most rows that they count.
fn no_row(row_bits: u32) -> u32 {
    (1 << row_bits) - 1
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rows of `word` by its start and the rows before it, told apart as a caller does.
    fn rows_of(words: &[u64], chains: &Chains, mut at: Option<u32>, word: u64) -> Vec<u32> {
        let mut found = Vec::new();
        while let Some(row) = at {
            if words[row as usize] == word {
                found.push(row);
            }
            at = chains.before(row);
        }
        found
    }

    #[test]
    fn each_word_finds_its_rows_last_first() {
        let spreads: [fn(u64) -> u64; 4] = [
            |n| n,
            |n| n << 44,
            |n| u64::MAX - n * 3,
            |n| n.wrapping_mul(0xd134_2543_de82_ef95),
        ];
        for spread in spreads {
            for rows in [0, 1, 2, 3, 7, 8, 1000, 4096] {
                let words: Vec<u64> = (0..rows).map(|n| spread(n % 700)).collect();
                let present: Vec<bool> = (0..rows).map(|n| n % 5 != 0).collect();
                let chains = Chains::new(&words, &present);
                let asked: Vec<u64> = (0..900).map(spread).collect();
                let may: Vec<bool> = (0..900).map(|n| n % 7 != 0).collect();
                let starts = chains.starts(&asked, &may);
                let mut found = vec![Vec::new(); asked.len()];
                for (&place, &row) in starts.places.iter().zip(&starts.rows) {
                    let word = asked[place as usize];
                    found[place as usize] = rows_of(&words, &chains, Some(row), word);
                }
                for (place, found) in found.iter().enumerate() {
                    let of_word = |&row: &u32| {
                        may[place] && present[row as usize] && words[row as usize] == asked[place]
                    };
                    let expected: Vec<u32> = (0..rows as u32).rev().filter(of_word).collect();
                    assert_eq!(*found, expected, "{rows} rows, word {}", asked[place]);
                }
            }
        }
    }

    /// Most words of no row are told from the heads alone.
    #[test]
    fn a_filter_drops_most_words_of_no_row() {
        let words: Vec<u64> = (0..40_000).map(|n| n * 8 + 3).collect();
        let present = vec![true; words.len()];
        let chains = Chains::new(&words, &present);
        let others: Vec<u64> = words.iter().map(|word| word + 1).collect();
        let kept = chains.starts(&others, &present).places.len();
        assert!(kept < words.len() / 8, "{kept} of {}", words.len());
    }
}
