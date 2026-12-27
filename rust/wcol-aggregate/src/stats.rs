//! What a reducer counts.

use crate::spill::SpillStats;
use crate::{frame, table};

/// What a reducer took and did: [`Self::new_groups`] of its rows inserted a group, and
/// [`Self::old_groups`] merged into one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReduceStats {
    /// Partial frames taken from the streams: their payloads' bytes.
    pub taken: frame::FrameStats,
    pub new_groups: u64,
    pub old_groups: u64,
    /// Rows the receiving table appended as groups of their own, unlooked-up ([`bypass`]):
    /// within `new_groups`.
    ///
    /// [`bypass`]: crate::bypass
    pub appended: u64,
    /// Columns of the table's states widened to hold a row.
    pub widenings: u64,
    /// Widenings of an empty table that held too few bytes for them, which gave up room to fit.
    pub refits: u64,
    pub spill: SpillStats,
    /// The group table at its fullest, and the ids its spills and output sort, one a group.
    pub table: table::TableMemory,
}

impl ReduceStats {
    pub fn absorb(&mut self, other: Self) {
        self.taken.absorb(other.taken);
        self.new_groups += other.new_groups;
        self.old_groups += other.old_groups;
        self.appended += other.appended;
        self.widenings += other.widenings;
        self.refits += other.refits;
        self.spill.absorb(other.spill);
        self.table.absorb(other.table);
    }
}
