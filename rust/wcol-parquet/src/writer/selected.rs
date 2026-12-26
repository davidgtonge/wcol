//! The rows of a batch that its selection keeps, walked without listing them.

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
    /// Every row `mask` keeps of a batch of `rows` rows. A mask of more rows than the batch
    /// keeps none past it, and one of fewer none past its own: counted here, once, so the
    /// walk never reads a bit it was not told of.
    pub(super) fn of(mask: Option<&'a [u32]>, rows: usize) -> Self {
        let kept = |mask: &[u32]| {
            let whole = mask.iter().take(rows / 32);
            let last = mask
                .get(rows / 32)
                .map_or(0, |word| word & !(u32::MAX << (rows % 32)));
            whole.map(|word| word.count_ones()).sum::<u32>() as usize + last.count_ones() as usize
        };
        let left = mask.map_or(rows, kept);
        Self {
            mask,
            next: 0,
            left,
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
    use super::Selected;

    /// Rows come in order, across words that keep none, and a copy reads them again; the
    /// first few stop there, and the rest go on from where they were left.
    #[test]
    fn kept_rows_are_walked_in_order_and_again() {
        let mask = [0b1001, 0, 0, 1 << 31 | 1 << 4, 1];
        let kept = [0, 3, 100, 127, 128];
        let rows = Selected::of(Some(&mask), 129);
        assert_eq!(rows.len(), 5);
        assert_eq!(rows.collect::<Vec<_>>(), kept);
        assert_eq!(rows.collect::<Vec<_>>(), kept);
        assert_eq!(rows.first(3).collect::<Vec<_>>(), kept[..3]);
        assert_eq!(rows.first(9).len(), 5);
        let mut rest = rows;
        assert_eq!(rest.nth(2), Some(100));
        assert_eq!(rest.collect::<Vec<_>>(), kept[3..]);
        assert_eq!(Selected::of(Some(&[0, 0]), 40).next(), None);
    }

    /// A mask is its batch's size by a check that release builds leave out
    /// (`OwnedWcolBatch::set_selection_mask`): bits past the batch's rows select nothing,
    /// in its last word or in words after it, and a mask of fewer words selects none past them.
    #[test]
    fn a_mask_selects_no_row_past_its_batch() {
        let mask = [1 << 31 | 1, 0b110, 1];
        assert_eq!(Selected::of(Some(&mask), 31).collect::<Vec<_>>(), [0]);
        assert_eq!(Selected::of(Some(&mask), 32).collect::<Vec<_>>(), [0, 31]);
        assert_eq!(
            Selected::of(Some(&mask), 34).collect::<Vec<_>>(),
            [0, 31, 33]
        );
        assert_eq!(
            Selected::of(Some(&mask), 200).collect::<Vec<_>>(),
            [0, 31, 33, 34, 64]
        );
        assert_eq!(Selected::of(Some(&mask), 0).len(), 0);
    }

    #[test]
    fn every_row_is_kept_without_a_mask() {
        let rows = Selected::of(None, 4);
        assert_eq!(rows.collect::<Vec<_>>(), [0, 1, 2, 3]);
        assert_eq!(rows.first(2).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(Selected::of(None, 0).len(), 0);
    }
}
