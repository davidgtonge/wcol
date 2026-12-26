//! What a reducer counts and times.

use crate::spill::SpillStats;
use crate::{frame, table};

/// Exclusive time inside [`step`]: each nanosecond of a step is charged to one bucket.
/// Hashing and table probes are inside `upsert_ns`; [`Self::new_groups`] vs
/// [`Self::old_groups`] splits insertion (copy of the incoming partial when there are no
/// sketches) from merge.
/// `step_ns` is the whole `step` body; [`Self::accounted_ns`] is the buckets without it.
///
/// [`step`]: crate::step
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
    /// Host events: commit, end, completions.
    pub apply_ns: u64,
    pub inspect_ns: u64,
    pub open_ns: u64,
    pub decode_ns: u64,
    pub upsert_ns: u64,
    pub grow_ns: u64,
    /// Breakdown of [`Self::grow_ns`]: reserve (alloc and copy of live data in every growing
    /// buffer, the groups' order and the sketch arena included, no zeroing of unused key/row
    /// capacity), EMPTY-init of new index slots, reinsert from stored hashes.
    pub grow_reserve_ns: u64,
    pub grow_slots_ns: u64,
    pub grow_reindex_ns: u64,
    /// Columns of the table's states widened to hold a row, and the time it took, within
    /// [`Self::grow_ns`].
    pub widenings: u64,
    pub widen_ns: u64,
    /// Widenings of an empty table that held too few bytes for them, which gave up room to fit.
    pub refits: u64,
    pub release_ns: u64,
    pub output_ns: u64,
    pub finalize_ns: u64,
    /// Drive/receive dispatch not in a named region.
    pub other_ns: u64,
    /// Whole [`step`] bodies. Host copies around `step` are outside this.
    ///
    /// [`step`]: crate::step
    pub step_ns: u64,
    /// Clock samples taken to charge the buckets (one [`std::time::Instant::now`] each).
    pub clocks: u64,
    pub spill: SpillStats,
    /// The group table at its fullest, and the ids its spills and output sort, one a group.
    pub table: table::TableMemory,
}

impl ReduceStats {
    /// Exclusive buckets inside [`step`], not including `step_ns` itself.
    ///
    /// [`step`]: crate::step
    pub fn accounted_ns(&self) -> u64 {
        self.apply_ns
            + self.inspect_ns
            + self.open_ns
            + self.decode_ns
            + self.upsert_ns
            + self.grow_ns
            + self.release_ns
            + self.output_ns
            + self.finalize_ns
            + self.other_ns
    }

    pub fn absorb(&mut self, other: Self) {
        self.taken.absorb(other.taken);
        self.new_groups += other.new_groups;
        self.old_groups += other.old_groups;
        self.appended += other.appended;
        self.apply_ns += other.apply_ns;
        self.inspect_ns += other.inspect_ns;
        self.open_ns += other.open_ns;
        self.decode_ns += other.decode_ns;
        self.upsert_ns += other.upsert_ns;
        self.grow_ns += other.grow_ns;
        self.grow_reserve_ns += other.grow_reserve_ns;
        self.grow_slots_ns += other.grow_slots_ns;
        self.grow_reindex_ns += other.grow_reindex_ns;
        self.widenings += other.widenings;
        self.widen_ns += other.widen_ns;
        self.refits += other.refits;
        self.release_ns += other.release_ns;
        self.output_ns += other.output_ns;
        self.finalize_ns += other.finalize_ns;
        self.other_ns += other.other_ns;
        self.step_ns += other.step_ns;
        self.clocks += other.clocks;
        self.spill.absorb(other.spill);
        self.table.absorb(other.table);
    }
}
