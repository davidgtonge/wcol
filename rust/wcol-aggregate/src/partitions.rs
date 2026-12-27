//! Items in order of their partitions: a combiner's groups or forwarded rows, by reducer, and a
//! spill's groups. Each partition's are a run of the order.

use core::ops::Range;

/// Put `items` in `order` by partition, item `j`'s being `partition[j]`, those of a partition as
/// they came: a counting sort. Its caller counts as it finds the partitions, as a pass here for
/// that ran up to 0.2% more instructions of queries that spill: `ends` comes with partition `p`'s
/// items counted in `ends[p + 1]`, and gets where each one's run ends.
pub(crate) fn sort(
    partition: &[u32],
    items: impl Iterator<Item = u32>,
    order: &mut [u32],
    ends: &mut [u32],
) {
    for p in 1..ends.len() {
        ends[p] += ends[p - 1];
    }
    // Where each partition's run starts, until its items are put.
    for (&p, item) in partition.iter().zip(items) {
        order[ends[p as usize] as usize] = item;
        ends[p as usize] += 1;
    }
}

/// The partition whose run holds the item at `next` of the order.
pub(crate) fn at(ends: &[u32], next: usize) -> u32 {
    ends.partition_point(|&end| end as usize <= next) as u32
}

/// Partition `p`'s run of the order.
pub(crate) fn run(ends: &[u32], p: usize) -> Range<usize> {
    let start = p.checked_sub(1).map_or(0, |before| ends[before]);
    start as usize..ends[p] as usize
}
