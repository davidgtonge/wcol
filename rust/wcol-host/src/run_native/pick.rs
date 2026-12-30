//! Which ready task an executor runs next: the earliest tier's, or one a seed picks.

use super::table::ReadyPlace;

/// Where, of the ready tasks, the one of the earliest tier is, then the first in plan order: scans
/// first.
pub(super) fn earliest_tier(ready: &[usize], tiers: &[u32]) -> Option<ReadyPlace> {
    let first = (ready.iter().enumerate()).min_by_key(|&(_, &at)| (tiers[at], at));
    first.map(|(place, _)| ReadyPlace(place))
}

/// A small seeded generator, so a seed names one interleaving on every machine.
pub(super) struct SplitMix(pub(super) u64);

impl SplitMix {
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}
