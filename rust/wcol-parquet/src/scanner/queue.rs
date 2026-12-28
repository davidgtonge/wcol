//! The row groups a scan was given and has not decoded.

use crate::alloc::room;
use crate::schedule::Chunk;
use crate::Error;

/// Row groups in the order given, the first being decoded, and their planned columns' chunks, as
/// many to each: a row group and its chunks come and go together.
pub(super) struct Queue {
    columns: usize,
    row_groups: Vec<usize>,
    /// Row group by row group, each in planned order.
    chunks: Vec<Chunk>,
}

impl Queue {
    /// An empty one, with room for `most` row groups of `columns` planned columns.
    pub fn new(columns: usize, most: usize) -> Result<Self, Error> {
        Ok(Self {
            columns,
            row_groups: room(most)?,
            chunks: room(columns.saturating_mul(most))?,
        })
    }

    /// Add `row_group`, whose planned columns' chunks are `chunks`.
    pub fn push(&mut self, row_group: usize, chunks: impl Iterator<Item = Chunk>) {
        self.row_groups.push(row_group);
        self.chunks.extend(chunks);
        debug_assert_eq!(self.chunks.len(), self.row_groups.len() * self.columns);
    }

    /// Drop the first row group.
    pub fn pop(&mut self) {
        self.row_groups.remove(0);
        self.chunks.drain(..self.columns);
    }

    pub fn row_groups(&self) -> &[usize] {
        &self.row_groups
    }

    pub fn chunks(&self) -> &[Chunk] {
        &self.chunks
    }

    /// The row groups, and their chunks to read on.
    pub fn parts(&mut self) -> (&[usize], &mut [Chunk]) {
        (&self.row_groups, &mut self.chunks)
    }
}
