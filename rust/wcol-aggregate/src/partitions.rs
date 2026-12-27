//! Items in order of their partitions: a combiner's groups or forwarded rows, by reducer, and a
//! spill's groups. Each partition's are a run of the order.

use core::ops::Range;

/// Put `items` in `order` by partition, those of a partition as they came: a counting sort. `of`
/// gives an item's, which `partition` holds meanwhile, or fails it. `ends` has a place for each
/// partition and one more, and gets where each one's run ends.
pub(crate) fn sort<E>(
    items: impl Iterator<Item = u32> + Clone,
    of: impl Fn(u32) -> Result<u32, E>,
    partition: &mut [u32],
    order: &mut [u32],
    ends: &mut [u32],
) -> Result<(), E> {
    ends.fill(0);
    for (item, slot) in items.clone().zip(&mut *partition) {
        let p = of(item)?;
        *slot = p;
        ends[p as usize + 1] += 1;
    }
    for p in 1..ends.len() {
        ends[p] += ends[p - 1];
    }
    // Where each partition's run starts, until its items are put.
    for (item, &p) in items.zip(&*partition) {
        order[ends[p as usize] as usize] = item;
        ends[p as usize] += 1;
    }
    Ok(())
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
