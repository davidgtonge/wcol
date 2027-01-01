//! The integers a rows output's rows hold, as bits ([`Keep::Bits`]): of many rows that share few,
//! or of any number of them in no more memory than their range takes.
//!
//! [`Keep::Bits`]: crate::tasks::scan::program::Keep::Bits

use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{IntValues, WcolBatch, WcolColumn};

use crate::kernels::integers::each_integer;
use crate::tasks::scan::program::{BitsOf, INTEGERS_A_ROW};

/// The rows of each batch it ends with.
const BATCH_ROWS: usize = 8192;

pub(crate) struct Seen {
    of: BitsOf,
    column: u32,
    words: Vec<u32>,
    count: u64,
    null: bool,
}

impl Seen {
    /// Of the one of `columns`.
    pub(super) fn new(of: BitsOf, columns: &[u32]) -> WcolResult<Self> {
        let &[column] = columns else {
            return Err("bits of the integers of one column".into());
        };
        let words = usize::try_from(of.span.div_ceil(INTEGERS_A_ROW));
        // As many as a row's high 32 bits count.
        let words = words.ok().filter(|words| *words <= 1 << 31);
        Ok(Self {
            of,
            column,
            words: vec![0; words.ok_or("bits of integers too far apart")?],
            count: 0,
            null: false,
        })
    }

    /// What one of `of` holds, with a batch of its rows.
    pub(super) fn bytes_for(of: &BitsOf) -> Option<usize> {
        let words = usize::try_from(of.span.div_ceil(INTEGERS_A_ROW)).ok()?;
        let batch = BATCH_ROWS * (size_of::<i64>() + 1);
        words.checked_mul(size_of::<u32>())?.checked_add(batch)
    }

    /// Whether it has more than are of use.
    pub(super) fn is_past_use(&self) -> bool {
        self.count > self.of.most
    }

    /// The integers of `batch`'s one column, in the rows that `selected` keeps.
    pub(super) fn add(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        let [column] = batch.columns else {
            return Err("bits of the integers of one column".into());
        };
        let Self {
            of,
            words,
            count,
            null,
            ..
        } = self;
        let mut is_outside = false;
        each_integer(*column, batch.row_count, selected, |_, value| {
            let Some(value) = value else {
                *null = true;
                return;
            };
            let bit = value.wrapping_sub(of.least) as u64;
            let word = usize::try_from(bit / INTEGERS_A_ROW).ok();
            match word.and_then(|word| words.get_mut(word)) {
                Some(word) => {
                    let own = 1 << (bit % INTEGERS_A_ROW);
                    *count += u64::from(*word & own == 0);
                    *word |= own;
                }
                None => is_outside = true,
            }
        })?;
        match is_outside {
            true => Err(WcolError::from(
                "a file's statistics leave out an integer it has",
            )),
            false => Ok(()),
        }
    }

    /// `f` of batches of its rows.
    pub(super) fn each_batch(
        &self,
        mut f: impl FnMut(&WcolBatch<'_>) -> WcolResult<()>,
    ) -> WcolResult<()> {
        let mut push = |values: &[i64], present: &[u8]| {
            let column = WcolColumn::I64 {
                column: self.column,
                values: IntValues::I64(values),
                present,
            };
            f(&WcolBatch::new(values.len(), 0, &[column])?)
        };
        let present = vec![1; BATCH_ROWS];
        let mut rows = Vec::with_capacity(BATCH_ROWS);
        for (at, &word) in self.words.iter().enumerate() {
            if word != 0 {
                rows.push((at as i64) << INTEGERS_A_ROW | i64::from(word));
            }
            if rows.len() == BATCH_ROWS {
                push(&rows, &present)?;
                rows.clear();
            }
        }
        if !rows.is_empty() {
            push(&rows, &present[..rows.len()])?;
        }
        if self.null {
            push(&[0], &[0])?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
