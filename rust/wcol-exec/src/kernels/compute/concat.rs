//! Text joined from parts, DuckDB's `||`: each part a text column, or an integer one, which
//! writes its decimal digits as DuckDB casts it to VARCHAR; or a pair of floats, by their
//! bytes. Rows are written plain in two
//! passes, each row's length and then its bytes, into a buffer grown at most once a batch.

use wcol_data::error::WcolResult;
use wcol_data::mask::for_each_set;
use wcol_data::{WcolBatch, WcolColumn};

use super::case::{each_float, each_int, each_text, summed};
use super::{is_float, is_text, read_column};
use crate::kernels::filter::{mark_selected, mask_room};

/// The most bytes an integer's digits take: `-9223372036854775808`.
pub(crate) const DIGITS: usize = 20;

pub struct Concat {
    parts: Vec<u32>,
    /// The rows the filter keeps, which alone are written.
    kept: Vec<u32>,
    /// A leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    /// The most bytes a batch writes: its parts' bounds.
    most: usize,
}

impl Concat {
    pub fn new(parts: &[u32], batch_rows: usize, most: usize) -> Self {
        Self {
            parts: parts.to_vec(),
            kept: mask_room(batch_rows),
            offsets: vec![0; batch_rows + 1],
            bytes: Vec::new(),
            most,
        }
    }

    /// Compute column `id` for `batch`'s rows that `selected` keeps (all without), and their
    /// presence into `present`: NULL where a part is, or the row is not selected. `batch` lends
    /// the columns before it.
    pub fn compute(
        &mut self,
        id: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let Self {
            parts,
            kept,
            offsets,
            bytes,
            most,
        } = self;
        mark_selected(kept, selected, rows);
        let (offsets, present) = (&mut offsets[..rows + 1], &mut present[..rows]);
        offsets.fill(0);
        present.fill(0);
        for_each_set(kept, |row| present[row] = 1);
        let part = |at: usize| read_column(batch, parts[at]);
        let needs = |what: &str| format!("|| column {id} needs {what}");
        for at in 0..parts.len() {
            each_part(part(at)?, kept, |row, text, valued| {
                offsets[row + 1] = offsets[row + 1].saturating_add(text.len() as u32);
                present[row] &= valued;
            })
            .map_err(needs)?;
        }
        summed(offsets, bytes, *most)
            .map_err(|end| format!("|| column {id}'s {end} bytes are past its {most}"))?;
        // Each row's start moves past each part it writes, to its end: then the starts move
        // up a row to be ends.
        for at in 0..parts.len() {
            each_part(part(at)?, kept, |row, text, _| {
                let start = offsets[row] as usize;
                bytes[start..start + text.len()].copy_from_slice(text);
                offsets[row] += text.len() as u32;
            })
            .map_err(needs)?;
        }
        offsets.copy_within(..rows, 1);
        offsets[0] = 0;
        Ok(())
    }

    /// Column `id`'s last batch of `rows` rows, whose presence is `present`.
    pub fn view<'a>(&'a self, id: u32, rows: usize, present: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::Utf8 {
            column: id,
            offsets: &self.offsets[..rows + 1],
            lengths: None,
            bytes: &self.bytes,
            present,
        }
    }
}

/// Each row of `column` that `mask` marks, as `put` takes it: its row, its text, an integer's
/// digits or a float's bytes, and its presence. A NULL row's text is any.
fn each_part(
    column: WcolColumn<'_>,
    mask: &[u32],
    mut put: impl FnMut(usize, &[u8], u8),
) -> Result<(), &'static str> {
    if is_text(column) {
        return each_text(column, mask, put);
    }
    if is_float(column) {
        return each_float(column, mask, |row, float, present| {
            put(row, &float.to_le_bytes(), present)
        });
    }
    let mut digits = [0; DIGITS];
    each_int(column, mask, |row, int, present| {
        put(row, decimal(int, &mut digits), present)
    })
}

/// `value`'s decimal digits, as DuckDB writes an integer, at the end of `buffer`.
pub(super) fn decimal(value: i64, buffer: &mut [u8; DIGITS]) -> &[u8] {
    let (mut at, mut rest) = (DIGITS, value.unsigned_abs());
    loop {
        at -= 1;
        buffer[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        at -= 1;
        buffer[at] = b'-';
    }
    &buffer[at..]
}

#[cfg(test)]
mod tests;
