//! Two texts compared as a value ([`ColumnExpr::Compare`]), byte by byte as DuckDB compares
//! VARCHARs. Two numbers are compared in [`super::number`].
//!
//! [`ColumnExpr::Compare`]: crate::program::compute::ColumnExpr::Compare

use wcol_data::error::WcolResult;
use wcol_data::mask::{for_each_set, words_for};
use wcol_data::{IntValues, WcolBatch, WcolColumn};
use wcol_predicate::CmpOp;

use super::case::kept_rows;
use super::{is_text, read_column};

pub(crate) struct TextCompare {
    op: CmpOp,
    left: u32,
    right: u32,
    /// The rows the filter keeps, which alone are compared: others may hold any span.
    kept: Vec<u32>,
    values: Vec<i64>,
}

impl TextCompare {
    pub(crate) fn new(op: CmpOp, left: u32, right: u32, batch_rows: usize) -> Self {
        Self {
            op,
            left,
            right,
            kept: Vec::with_capacity(words_for(batch_rows)),
            values: vec![0; batch_rows],
        }
    }

    /// Compute column `id` for `batch`'s rows that `selected` keeps (all without), and their
    /// presence into `nulls`: NULL where either text is, or the row is not selected.
    pub(crate) fn compute(
        &mut self,
        id: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let left = read_column(batch, self.left)?;
        let right = read_column(batch, self.right)?;
        if !is_text(left) || !is_text(right) {
            return Err(format!("computed column {id} needs two texts").into());
        }
        kept_rows(&mut self.kept, selected, rows);
        let (kept, out, nulls) = (&self.kept, &mut self.values[..rows], &mut nulls[..rows]);
        nulls.fill(0);
        // Equality alone reads no text of another length.
        match self.op {
            CmpOp::Eq => each_pair(left, right, kept, out, nulls, |a, b| a == b),
            CmpOp::NotEq => each_pair(left, right, kept, out, nulls, |a, b| a != b),
            op => each_pair(left, right, kept, out, nulls, |a, b| op.holds(a.cmp(b))),
        }
        Ok(())
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `nulls`.
    pub(crate) fn view<'a>(&'a self, id: u32, rows: usize, nulls: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::I64 {
            column: id,
            values: IntValues::I64(&self.values[..rows]),
            nulls,
        }
    }
}

/// Whether `f` holds of `left`'s and `right`'s texts on each row `mask` marks where neither is
/// NULL, into `out`, and that it is present into `nulls`.
fn each_pair(
    left: WcolColumn<'_>,
    right: WcolColumn<'_>,
    mask: &[u32],
    out: &mut [i64],
    nulls: &mut [u8],
    f: impl Fn(&[u8], &[u8]) -> bool,
) {
    let (left_present, right_present) = (left.nulls(), right.nulls());
    for_each_set(mask, |row| {
        if left_present[row] & right_present[row] != 0 {
            out[row] = i64::from(f(left.text(row), right.text(row)));
            nulls[row] = 1;
        }
    });
}

#[cfg(test)]
mod tests;
