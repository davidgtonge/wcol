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

/// The most range workers for `estimated_bytes` of rows on a host of `threads` whose tasks share
/// `memory`, each reserving `worker_bytes` of it: one a thread, as far as twice the rows' bytes and
/// the workers' own fit in `memory`, and the workers' in a quarter of it.
///
/// The rows' estimate is too low for text that a dictionary holds once and many rows repeat. The
/// quarter leaves such an export room all the same, unless it takes about three quarters of
/// `memory` by itself: only then may more workers fail what two ran.
pub fn shared_partitions(
    threads: u32,
    estimated_bytes: u64,
    memory: u64,
    worker_bytes: u64,
) -> u32 {
    let beside_rows = memory.saturating_sub(estimated_bytes.saturating_mul(2));
    let workers = beside_rows.min(memory / 4) / worker_bytes.max(1);
    u32::try_from(workers)
        .unwrap_or(u32::MAX)
        .min(threads)
        .min(MOST)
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

    #[test]
    fn range_workers_that_share_a_host_stop_at_its_threads_its_rows_and_a_quarter_of_it() {
        // Of 80 bytes, 20 hold the workers of 5.
        let workers = |threads, rows| shared_partitions(threads, rows, 80, 5);
        assert_eq!(workers(3, 0), 3);
        assert_eq!(workers(4, 0), 4);
        assert_eq!(workers(5, 0), 4);
        assert_eq!(shared_partitions(5, 0, 79, 5), 3);
        // Twice 30 leaves 20 for them.
        assert_eq!(workers(8, 30), 4);
        assert_eq!(workers(8, 31), 3);
        assert_eq!(workers(8, 40), 0);
        assert_eq!(workers(8, u64::MAX), 0);
        assert_eq!(shared_partitions(u32::MAX, 0, u64::MAX, 1), MOST);
    }
}
