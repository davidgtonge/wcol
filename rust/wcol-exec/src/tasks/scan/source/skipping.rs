//! The row groups a scan passes over unread, by their footer bounds and the last bound given.

use std::mem::size_of;

use wcol_predicate::Predicate;

use crate::tasks::scan::program::ingest::IngestGroup;

/// What passes over a row group unread: the last bound given ([`ParquetScan::bound`]), and
/// the footer bounds of each row group's planned columns that it tests
/// ([`int_range`](crate::tasks::scan::program::ingest::IngestGroupChunk::int_range)).
pub(super) struct Skipping {
    bound: Bound,
    /// Row group major, a range a planned column; empty where no chunk has bounds.
    pub(super) ranges: Vec<Option<(i64, i64)>>,
    columns: usize,
    /// The scanner's room with no row group queued.
    window: usize,
}

/// The bound a scan passes over row groups by.
enum Bound {
    /// The scan holds row groups back for its first ([`Skipping::room`]): until one is given, or
    /// the scanner ends its row group queued without one. Never where no chunk has bounds.
    Awaited,
    /// None is given, and the scan reads on without: one may still be.
    Unbounded,
    Given(Predicate),
}

impl Skipping {
    pub(super) fn new(groups: &[IngestGroup], columns: &[u32], window: usize) -> Self {
        let range = |group: &IngestGroup, column: u32| {
            let chunk = group.chunks.iter().find(|chunk| chunk.column == column);
            chunk.and_then(|chunk| chunk.int_range)
        };
        let ranges = match bounded(groups) {
            true => groups
                .iter()
                .flat_map(|group| columns.iter().map(|&column| range(group, column)))
                .collect(),
            false => Vec::new(),
        };
        Self {
            bound: match ranges.is_empty() {
                true => Bound::Unbounded,
                false => Bound::Awaited,
            },
            ranges,
            columns: columns.len(),
            window,
        }
    }

    /// Pass over row groups by `bound` from now on.
    pub(super) fn give(&mut self, bound: Predicate) {
        self.bound = Bound::Given(bound);
    }

    /// Read on as a scan without bounds, if it still awaits its first.
    pub(super) fn stop_waiting(&mut self) {
        if let Bound::Awaited = self.bound {
            self.bound = Bound::Unbounded;
        }
    }

    /// How much of the scanner's `room` the scan fills: while it awaits its first bound, all
    /// but `window - 1`, so that one row group is queued at a time, and the bound it gives
    /// passes over the rest unread rather than after a window of them. None leaves the ask
    /// open. A room asked for only grows as the scanner ends row groups, so it never
    /// overfills.
    pub(super) fn room(&self, room: usize) -> usize {
        match self.bound {
            Bound::Awaited => room.saturating_sub(self.window.saturating_sub(1)),
            Bound::Unbounded | Bound::Given(_) => room,
        }
    }

    /// Whether the bound passes no row of footer row group `g`, by its column's footer bounds.
    pub(super) fn excludes(&self, g: usize) -> bool {
        let Bound::Given(bound) = &self.bound else {
            return false;
        };
        let Some(column) = bound.column() else {
            return false;
        };
        let at = g * self.columns + column as usize;
        self.ranges
            .get(at)
            .copied()
            .flatten()
            .is_some_and(|(min, max)| !bound.may_pass_int_range(min, max))
    }
}

/// What a scan of `groups`, `columns` planned columns, keeps of their footer bounds
/// ([`Skipping`]).
pub fn skipping_bytes(groups: &[IngestGroup], columns: usize) -> usize {
    match bounded(groups) {
        true => groups.len() * columns * size_of::<Option<(i64, i64)>>(),
        false => 0,
    }
}

/// Whether any chunk of `groups` has footer bounds.
fn bounded(groups: &[IngestGroup]) -> bool {
    groups
        .iter()
        .any(|group| group.chunks.iter().any(|chunk| chunk.int_range.is_some()))
}
