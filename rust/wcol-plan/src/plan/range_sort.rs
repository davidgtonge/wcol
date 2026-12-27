//! Distributed global sort planning: how many partitions a sort needs.

use wcol_exec::kernels::sort::DEFAULT_SORT_BYTE_BUDGET;

/// The estimated bytes planned for each partition: nine tenths of what its sort may hold, as
/// partitions are not even.
const PARTITION_BYTES: u64 = DEFAULT_SORT_BYTE_BUDGET as u64 / 10 * 9;

/// The partitions, two or more, that hold `estimated_bytes` of rows to sort; `None` if that
/// takes more than `most`.
pub fn sort_partitions(estimated_bytes: u64, most: u32) -> Option<u32> {
    let needed = estimated_bytes.div_ceil(PARTITION_BYTES).max(2);
    u32::try_from(needed).ok().filter(|&needed| needed <= most)
}

/// Whether `estimated_bytes` of rows to sort are no more than one partition's.
pub fn fits_one(estimated_bytes: u64) -> bool {
    estimated_bytes <= PARTITION_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sort_takes_one_more_partition_until_there_are_no_more() {
        assert_eq!(sort_partitions(0, 128), Some(2));
        for partitions in 2..=128 {
            let full = u64::from(partitions) * PARTITION_BYTES;
            assert_eq!(sort_partitions(full, 128), Some(partitions));
            let next = Some(partitions + 1).filter(|&next| next <= 128);
            assert_eq!(sort_partitions(full + 1, 128), next);
        }
        assert_eq!(sort_partitions(u64::MAX, 128), None);
    }
}
