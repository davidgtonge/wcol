//! How a hash graph numbers its reducers, and which of them its finaliser reads: decided from
//! counts alone, before any task is made (`hash_graph::build_hash_graph`).
//!
//! A scan combines a family of aggregates for each computation it needs, and sends each
//! family's partials by hash to one reducer a partition. Families that partition by the group
//! keys each hold a part of the same groups on one partition, and a reducer may join them
//! there, where the host runs a reducer that reads reducers and it has a port for each.

use core::ops::Range;

use crate::plan::physical_plan::{CrossSlot, HashKeys};
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;

/// What a hash graph is laid out from.
#[derive(Clone, Copy, Debug)]
pub(super) struct HashShape {
    pub scans: u32,
    /// The computations each scan combines, at least one.
    pub families: u32,
    pub partitions: u32,
    pub keys: HashKeys,
    /// The first family has aggregates other than distinct counts: its reducers read the scans'
    /// partials of those.
    pub ordinary: bool,
    pub cross_slot: CrossSlot,
}

/// How the families' reducers of a partition come together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Join {
    /// In the finaliser, which reads every reducer: one family, or several it must merge.
    Finaliser,
    /// In the first family's reducer, which reads the other families' beside the scans.
    FirstFamily,
    /// In a reducer of its own, which reads every family's: each aggregate is a distinct count.
    Apart,
}

/// A hash graph's reducers. They are numbered a family's partitions after another's, any that
/// join first, which are then all that the finaliser reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HashLayout {
    scans: u32,
    families: u32,
    partitions: u32,
    pub join: Join,
    /// The reducers the finaliser reads hold whole groups; if not, its merge makes them.
    pub whole: bool,
}

impl HashLayout {
    pub fn of(shape: HashShape) -> Self {
        let HashShape {
            scans,
            families,
            partitions,
            ..
        } = shape;
        let by_group = shape.keys == HashKeys::Groups;
        let join = match shape.ordinary {
            true => Join::FirstFamily,
            false => Join::Apart,
        };
        let layout = |join| Self {
            scans,
            families,
            partitions,
            join,
            whole: by_group && (families == 1 || join != Join::Finaliser),
        };
        let joined = layout(join);
        let joins = by_group
            && families > 1
            && shape.cross_slot == CrossSlot::Thread
            && joined.joining_inputs().unwrap_or(0) as usize <= MAX_STREAM_INPUT_PORTS;
        match joins {
            true => joined,
            false => layout(Join::Finaliser),
        }
    }

    /// The output ports of a scan: one for each family's partition.
    pub fn scan_ports(&self) -> u32 {
        self.partitions.saturating_mul(self.families)
    }

    /// The streams a joining reducer reads, where reducers join: the scans' and the other
    /// families', or every family's.
    pub fn joining_inputs(&self) -> Option<u32> {
        match self.join {
            Join::Finaliser => None,
            Join::FirstFamily => Some(self.scans + self.families - 1),
            Join::Apart => Some(self.families),
        }
    }

    /// The number of the first reducer that reads scans: a scan's first port goes to it.
    pub fn first_fed(&self) -> u32 {
        match self.join {
            Join::Apart => self.partitions,
            Join::Finaliser | Join::FirstFamily => 0,
        }
    }

    pub fn reducers(&self) -> u32 {
        self.first_fed() + self.scan_ports()
    }

    /// How many reducers the finaliser reads, the first of them.
    pub fn outputs(&self) -> u32 {
        match self.join {
            Join::Finaliser => self.reducers(),
            Join::FirstFamily | Join::Apart => self.partitions,
        }
    }

    /// The numbers of `family`'s reducers: `None` for the first where its are the joining ones.
    pub fn family(&self, family: u32) -> Option<Range<u32>> {
        let first = self.first_fed() + family * self.partitions;
        (self.join != Join::FirstFamily || family > 0).then_some(first..first + self.partitions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(scans: u32, families: u32, ordinary: bool) -> HashShape {
        HashShape {
            scans,
            families,
            partitions: 4,
            keys: HashKeys::Groups,
            ordinary,
            cross_slot: CrossSlot::Thread,
        }
    }

    #[test]
    fn one_family_has_a_reducer_a_partition_that_the_finaliser_reads() {
        let layout = HashLayout::of(shape(3, 1, true));
        assert_eq!((layout.join, layout.whole), (Join::Finaliser, true));
        assert_eq!((layout.scan_ports(), layout.reducers()), (4, 4));
        assert_eq!((layout.first_fed(), layout.outputs()), (0, 4));
        assert_eq!(layout.family(0), Some(0..4));
        // By a group and a value, a group is on many reducers.
        let by_value = HashLayout::of(HashShape {
            keys: HashKeys::GroupsAndValue(7),
            ..shape(3, 1, false)
        });
        assert_eq!((by_value.join, by_value.whole), (Join::Finaliser, false));
    }

    #[test]
    fn the_first_familys_reducers_join_the_others_beside_the_scans() {
        let layout = HashLayout::of(shape(2, 3, true));
        assert_eq!((layout.join, layout.whole), (Join::FirstFamily, true));
        assert_eq!(layout.joining_inputs(), Some(4));
        assert_eq!((layout.scan_ports(), layout.reducers()), (12, 12));
        assert_eq!((layout.first_fed(), layout.outputs()), (0, 4));
        let families: Vec<_> = (0..3).map(|family| layout.family(family)).collect();
        assert_eq!(families, [None, Some(4..8), Some(8..12)]);
    }

    #[test]
    fn distinct_counts_alone_are_joined_by_reducers_of_their_own() {
        let layout = HashLayout::of(shape(2, 2, false));
        assert_eq!((layout.join, layout.whole), (Join::Apart, true));
        assert_eq!(layout.joining_inputs(), Some(2));
        assert_eq!((layout.scan_ports(), layout.reducers()), (8, 12));
        assert_eq!((layout.first_fed(), layout.outputs()), (4, 4));
        assert_eq!(
            [layout.family(0), layout.family(1)],
            [Some(4..8), Some(8..12)]
        );
    }

    #[test]
    fn the_finaliser_joins_what_no_reducer_can() {
        let unjoined = |shape| {
            let layout = HashLayout::of(shape);
            assert_eq!((layout.join, layout.whole), (Join::Finaliser, false));
            assert_eq!(layout.joining_inputs(), None);
            assert_eq!(
                (layout.first_fed(), layout.outputs()),
                (0, layout.reducers())
            );
            assert_eq!(layout.family(0), Some(0..4));
        };
        // Off the native host no reducer reads reducers.
        unjoined(HashShape {
            cross_slot: CrossSlot::DoRpcWcs,
            ..shape(2, 3, true)
        });
        // Nor do families that do not partition by the group keys alone.
        unjoined(HashShape {
            keys: HashKeys::GroupsAndValue(7),
            ..shape(2, 3, true)
        });
        // A reducer has a port for each stream it reads, and no more.
        let ports = MAX_STREAM_INPUT_PORTS as u32;
        unjoined(shape(ports, 2, true));
        let fits = HashLayout::of(shape(ports - 1, 2, true));
        assert_eq!(fits.joining_inputs(), Some(ports));
    }
}
