//! What a reducer's spills moved, counted for [`crate::ReduceStats`].

use crate::table::Part;

/// What a reducer's spills moved: a run is counted once it is sealed, and a read as it is issued.
/// A failed one fails the job, so nothing counted is undone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillStats {
    /// Runs spilled from the table: the groups written to them and their bytes.
    pub spilled: Volume,
    /// Segments rebuilds read (as `runs`): the groups taken from them and the bytes read.
    pub read: Volume,
    /// Spills started because the host refused to grow the table.
    pub refused: Triggers,
    /// Spills started because the table was already at its planned size. The rest of
    /// `spilled.runs` are the groups resident once the streams end, or once a partition that
    /// split is read.
    pub at_size: Triggers,
    /// Bytes of spilled blocks kept in memory rather than written to the host, within
    /// `spilled.bytes`.
    pub in_memory: u64,
    /// Partitions rebuilt.
    pub rebuilt: u64,
    /// Partitions that filled the table while rebuilt, and split.
    pub split: u64,
    /// The bytes this reducer's sealed runs hold on the host, which keeps them until the task
    /// ends. Summed across reducers, what they held at once.
    pub peak_run_bytes: u64,
}

/// Spills, by what the full table needed: room for more groups, key bytes or sketch bytes, or a
/// wider state column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Triggers {
    pub groups: u64,
    pub keys: u64,
    pub sketches: u64,
    pub widen: u64,
}

impl Triggers {
    pub fn total(&self) -> u64 {
        self.groups + self.keys + self.sketches + self.widen
    }

    /// The spills for want of the table's `part`.
    pub(crate) fn of(&mut self, part: Part) -> &mut u64 {
        match part {
            Part::Groups => &mut self.groups,
            Part::Keys => &mut self.keys,
            Part::Sketches => &mut self.sketches,
        }
    }

    fn absorb(&mut self, other: Self) {
        self.groups += other.groups;
        self.keys += other.keys;
        self.sketches += other.sketches;
        self.widen += other.widen;
    }
}

/// Runs, groups (`records`) and bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Volume {
    pub runs: u64,
    pub records: u64,
    pub bytes: u64,
}

impl SpillStats {
    pub fn absorb(&mut self, other: Self) {
        self.spilled.absorb(other.spilled);
        self.read.absorb(other.read);
        self.refused.absorb(other.refused);
        self.at_size.absorb(other.at_size);
        self.in_memory += other.in_memory;
        self.rebuilt += other.rebuilt;
        self.split += other.split;
        self.peak_run_bytes += other.peak_run_bytes;
    }
}

impl Volume {
    pub(super) fn absorb(&mut self, other: Self) {
        self.runs += other.runs;
        self.records += other.records;
        self.bytes += other.bytes;
    }
}
