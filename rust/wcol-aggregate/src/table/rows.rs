//! A table's groups read where they lie, as rows of a frame.

use super::GroupTable;
use crate::frame;

/// Groups `ids` of a table, read where they lie: what a frame is written from, a partition of
/// a combiner's flush or a reducer's output.
pub(crate) struct TableRows<'a, I> {
    pub(crate) table: &'a GroupTable,
    pub(crate) ids: I,
    /// Each of the table's aggregates' first word in a row of the frame: where the table's own
    /// rows have it ([`Columns::starts`]), or padded ([`crate::Config::emit`]).
    ///
    /// [`Columns::starts`]: crate::columns::Columns::starts
    pub(crate) at: &'a [usize],
    /// Room for one row of the frame. Its words of no aggregate of the table are zeros.
    pub(crate) row: &'a mut [u64],
}

impl<I: Iterator<Item = u32> + Clone> TableRows<'_, I> {
    fn id(&self, i: usize) -> u32 {
        self.ids.clone().nth(i).expect("a group of the frame")
    }
}

impl<I: ExactSizeIterator<Item = u32> + Clone> frame::Rows for TableRows<'_, I> {
    fn count(&self) -> usize {
        self.ids.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.table.key(self.id(i) as usize)
    }

    fn hash(&self, i: usize) -> u64 {
        self.table.hash(self.id(i) as usize)
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        let id = core::iter::once(self.id(i));
        self.table.put_rows(id, (self.at, words), self.row);
        // Held states' slots still point into the table's.
        (self.row, self.table.sketches())
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        if words > self.table.states.row_words() {
            out.fill(0);
        }
        self.table.put_rows(self.ids.clone(), (self.at, words), out);
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        self.table.put_keys(self.ids.clone(), ends, bytes, hashes)
    }
}
