//! Distributed global sort planning: how many partitions a sort needs.

use wcol_exec::kernels::sort::DEFAULT_SORT_BYTE_BUDGET;
use wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS;

/// The estimated bytes planned for each partition: nine tenths of what its sort may hold, as
/// partitions are not even.
const PARTITION_BYTES: u64 = DEFAULT_SORT_BYTE_BUDGET as u64 / 10 * 9;

/// The most partitions: a scan has an output port for each.
pub const MOST: u32 = MAX_STREAM_OUTPUT_PORTS as u32;

/// All the memory of a Workers isolate, which a range worker has at most.
const ISOLATE_BYTES: u64 = 128 * 1024 * 1024;

/// The partitions, two or more, that hold `estimated_bytes` of rows to sort, or [`MOST`], which
/// then hold more each.
pub fn sort_partitions(estimated_bytes: u64) -> u32 {
    let needed = estimated_bytes.div_ceil(PARTITION_BYTES);
    needed.clamp(2, u64::from(MOST)) as u32
}

/// Whether `estimated_bytes` of rows to sort are no more than one partition's.
pub fn fits_one(estimated_bytes: u64) -> bool {
    estimated_bytes <= PARTITION_BYTES
}

/// Whether an even share of `estimated_bytes` for each of `partitions` is within an isolate that
/// held nothing else.
pub fn fits_isolates(estimated_bytes: u64, partitions: u32) -> bool {
    estimated_bytes.div_ceil(u64::from(partitions)) <= ISOLATE_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sort_takes_one_more_partition_until_there_are_no_more() {
        assert_eq!(sort_partitions(0), 2);
        for partitions in 2..=MOST {
            let full = u64::from(partitions) * PARTITION_BYTES;
            assert_eq!(sort_partitions(full), partitions);
            assert_eq!(sort_partitions(full + 1), (partitions + 1).min(MOST));
        }
        assert_eq!(sort_partitions(u64::MAX), MOST);
    }
}
