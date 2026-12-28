//! The rows of a batch that a selection keeps, walked without listing them.

use wcol_data::SelectionMask;

/// The next `left` rows a batch's selection keeps, from row `next` on, ascending. Copied to
/// read the same rows again, once for each column.
#[derive(Clone, Copy)]
pub(super) struct Selected<'a> {
    /// A bit a row, set where it is kept ([`wcol_data::mask`]); none if every row is.
    mask: Option<&'a [u32]>,
    next: usize,
    left: usize,
}

impl<'a> Selected<'a> {
    /// The rows `mask` keeps of its own.
    pub(super) fn of(mask: &'a SelectionMask) -> Self {
        Self {
            mask: mask.words(),
            next: 0,
            left: mask.selected_count() as usize,
        }
    }

    /// The first `rows` of them.
    pub(super) fn first(self, rows: usize) -> Self {
        Self {
            left: rows.min(self.left),
            ..self
        }
    }
}

impl Iterator for Selected<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        self.left = self.left.checked_sub(1)?;
        if let Some(mask) = self.mask {
            // A row is left, so a bit at or after `next` is set: a word of none is passed whole.
            loop {
                let word = mask[self.next >> 5] >> (self.next & 31);
                if word != 0 {
                    self.next += word.trailing_zeros() as usize;
                    break;
                }
                self.next = (self.next | 31) + 1;
            }
        }
        self.next += 1;
        Some(self.next - 1)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for Selected<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows come in order, across words that keep none, and a copy reads them again; the
    /// first few stop there, and the rest go on from where they were left.
    #[test]
    fn kept_rows_are_walked_in_order_and_again() {
        let mut mask = SelectionMask::with_rows(129);
        assert_eq!(Selected::of(&mask).next(), None);
        let kept = [0, 3, 100, 127, 128];
        kept.iter().for_each(|&row| mask.set_selected(row, true));
        let rows = Selected::of(&mask);
        assert_eq!(rows.len(), 5);
        assert_eq!(rows.collect::<Vec<_>>(), kept);
        assert_eq!(rows.collect::<Vec<_>>(), kept);
        assert_eq!(rows.first(3).collect::<Vec<_>>(), kept[..3]);
        assert_eq!(rows.first(9).len(), 5);
        let mut rest = rows;
        assert_eq!(rest.nth(2), Some(100));
        assert_eq!(rest.collect::<Vec<_>>(), kept[3..]);
    }

    #[test]
    fn a_full_mask_keeps_every_row() {
        let all = SelectionMask::all(4);
        let rows = Selected::of(&all);
        assert_eq!(rows.collect::<Vec<_>>(), [0, 1, 2, 3]);
        assert_eq!(rows.first(2).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(Selected::of(&SelectionMask::all(0)).len(), 0);
    }
}
