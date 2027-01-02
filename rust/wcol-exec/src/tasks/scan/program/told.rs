//! What some of a graph's scans tell others: the integers of a column of the rows that they send, so
//! that scans which open once they have ended read no row of any other.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use wcol_data::error::WcolResult;
use wcol_data::WcolBatch;
use wcol_predicate::{Bits, Literal, Predicate};

use crate::program::native::NativeHost;

/// A column of a scan, and the integers that it adds its own to, or tests its rows for.
#[derive(Clone, Debug)]
pub struct Told {
    pub column: u32,
    pub integers: Arc<Integers>,
    pub host: NativeHost,
}

/// Integers near each other, which scans on several threads add to at once.
#[derive(Debug)]
pub struct Integers {
    least: i64,
    words: Box<[AtomicU64]>,
    /// The same, once all are there: a test of them reads no atomic, which would keep it from vector
    /// lanes.
    all: OnceLock<Bits>,
}

impl PartialEq for Told {
    fn eq(&self, other: &Self) -> bool {
        self.column == other.column && Arc::ptr_eq(&self.integers, &other.integers)
    }
}

impl Told {
    /// Add those of the rows of `batch` that `selected` keeps (mask words; all without).
    pub(crate) fn add(&self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> WcolResult<()> {
        let mut columns = batch.columns.iter();
        let column = columns.find(|column| column.column() == self.column);
        let column = column.ok_or("a scan tells of a column that it does not send")?;
        column.each_int(batch.row_count, selected, |_, value| {
            if let Some(value) = value {
                self.integers.add(value);
            }
        })
    }

    /// The column's test for `integers`.
    pub fn test(&self, integers: Bits) -> Predicate {
        Predicate::In {
            column: self.column,
            values: vec![Literal::Ints(integers)],
            negated: false,
        }
    }
}

impl Integers {
    /// Of the `span` ones from `least` on, none yet.
    pub fn within(least: i64, span: u64) -> Self {
        Self {
            least,
            words: (0..span.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            all: OnceLock::new(),
        }
    }

    /// Add `v`, if it is one of the span.
    #[inline(always)]
    fn add(&self, v: i64) {
        let bit = v.wrapping_sub(self.least) as u64;
        let word = usize::try_from(bit / 64).ok();
        let Some(word) = word.and_then(|at| self.words.get(at)) else {
            return;
        };
        let own = 1 << (bit % 64);
        // Most are there already where many rows share a key, and a load is shared by all threads.
        if word.load(Ordering::Relaxed) & own == 0 {
            word.fetch_or(own, Ordering::Relaxed);
        }
    }

    /// Those that were added, for every scan that tests for them: none may be added once any asks.
    pub fn all(&self) -> Bits {
        let words = || self.words.iter().map(|word| word.load(Ordering::Relaxed));
        let all = self.all.get_or_init(|| Bits {
            least: self.least,
            words: words().collect(),
        });
        all.clone()
    }

    /// What they hold, as they are added to and as they are tested for.
    pub fn bytes(&self) -> usize {
        2 * size_of_val(&*self.words)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::{OwnedColumn, OwnedWcolBatch};

    /// They are those of the rows kept that lie in the span, wherever that lies, but for a NULL.
    #[test]
    fn integers_are_those_of_the_rows_kept_within_the_span() {
        const SPAN: i64 = 131;
        for least in [i64::MIN, -65, 0, i64::MAX - SPAN + 1] {
            let integers = Arc::new(Integers::within(least, SPAN as u64));
            assert_eq!(integers.bytes(), 48);
            let told = Told {
                column: 3,
                integers: Arc::clone(&integers),
                host: NativeHost::HERE.unwrap(),
            };
            // One at each end of the span and of a word, one twice, one past each end of the words,
            // a NULL, and one that is left out.
            let values = [0, 63, 64, 130, 64, -1, 192, 5, 6].map(|at| least.wrapping_add(at));
            let present = vec![1, 1, 1, 1, 1, 1, 1, 0, 1];
            let column = OwnedColumn::i64(3, values.to_vec(), present);
            let batch = OwnedWcolBatch::of_columns(vec![column]).unwrap();
            let mut columns = Vec::new();
            let view = batch.view_with(&mut columns);
            told.add(&view, Some(&[0b1111_1111])).unwrap();
            let all = integers.all();
            assert_eq!(all, Bits::of(values.into_iter().take(4), 24).unwrap());
            assert_eq!(told.test(all.clone()).column(), Some(3));
            // Every scan that asks has the same ones.
            assert!(Arc::ptr_eq(&all.words, &integers.all().words));
        }
    }
}
