//! Two texts compared as a value ([`ColumnExpr::Compare`]), byte by byte as DuckDB compares
//! VARCHARs, or one matched with the other as its pattern ([`ColumnExpr::Like`]). Two numbers are
//! compared in [`super::number`].
//!
//! [`ColumnExpr::Compare`]: crate::program::compute::ColumnExpr::Compare
//! [`ColumnExpr::Like`]: crate::program::compute::ColumnExpr::Like

use wcol_data::error::WcolResult;
use wcol_data::mask::for_each_set;
use wcol_data::{IntValues, WcolBatch, WcolColumn};
use wcol_predicate::{like, CmpOp};

use super::{is_text, read_column};
use crate::kernels::filter::{mark_selected, mask_room};

/// What is asked of two texts.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TextTest {
    Compare(CmpOp),
    /// Whether the left is LIKE the right.
    Like,
}

pub(crate) struct TextCompare {
    test: TextTest,
    left: u32,
    right: u32,
    /// The rows the filter keeps, which alone are compared: others may hold any span.
    kept: Vec<u32>,
    values: Vec<i64>,
}

impl TextCompare {
    pub(crate) fn new(test: TextTest, left: u32, right: u32, batch_rows: usize) -> Self {
        Self {
            test,
            left,
            right,
            kept: mask_room(batch_rows),
            values: vec![0; batch_rows],
        }
    }

    /// Compute column `id` for `batch`'s rows that `selected` keeps (all without), and their
    /// presence into `present`: NULL where either text is, or the row is not selected.
    pub(crate) fn compute(
        &mut self,
        id: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let left = read_column(batch, self.left)?;
        let right = read_column(batch, self.right)?;
        if !is_text(left) || !is_text(right) {
            return Err(format!("computed column {id} needs two texts").into());
        }
        mark_selected(&mut self.kept, selected, rows);
        let (kept, out, present) = (&self.kept, &mut self.values[..rows], &mut present[..rows]);
        present.fill(0);
        // Equality alone reads no text of another length.
        match self.test {
            TextTest::Compare(CmpOp::Eq) => {
                each_pair(left, right, kept, out, present, |a, b| a == b)
            }
            TextTest::Compare(CmpOp::NotEq) => {
                each_pair(left, right, kept, out, present, |a, b| a != b)
            }
            TextTest::Compare(op) => {
                each_pair(left, right, kept, out, present, |a, b| op.holds(a.cmp(b)))
            }
            TextTest::Like => each_pair(left, right, kept, out, present, like),
        }
        Ok(())
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `present`.
    pub(crate) fn view<'a>(&'a self, id: u32, rows: usize, present: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::I64 {
            column: id,
            values: IntValues::I64(&self.values[..rows]),
            present,
        }
    }
}

/// Whether `f` holds of `left`'s and `right`'s texts on each row `mask` marks where neither is
/// NULL, into `out`, and that it is present into `present`.
fn each_pair(
    left: WcolColumn<'_>,
    right: WcolColumn<'_>,
    mask: &[u32],
    out: &mut [i64],
    present: &mut [u8],
    f: impl Fn(&[u8], &[u8]) -> bool,
) {
    let (left_present, right_present) = (left.present(), right.present());
    for_each_set(mask, |row| {
        if left_present[row] & right_present[row] != 0 {
            out[row] = i64::from(f(left.text(row), right.text(row)));
            present[row] = 1;
        }
    });
}

#[cfg(test)]
mod tests;
