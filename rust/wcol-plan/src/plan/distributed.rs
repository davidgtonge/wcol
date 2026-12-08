//! Distributed placement: partition row groups in the **physical planner** (Rust-owned).
//!
//! TypeScript (or any host) only runs `N` worker programs and a coordinator merge graph;
//! it does not implement SQL merge logic or ad-hoc sharding.

use crate::ops::ReduceOp;
use crate::stream::partials::PartialStateWcol;

/// Merge worker aggregate partials with [`ReduceOp`].
pub fn coordinator_reduce_partials(
    worker_partials: Vec<PartialStateWcol>,
) -> Result<PartialStateWcol, String> {
    if worker_partials.is_empty() {
        return Err("coordinator reduce: no worker partials".into());
    }
    let mut reduce = ReduceOp::new();
    for partial in worker_partials {
        reduce.push(partial)?;
    }
    reduce.finish_state()
}

/// How a row-export worker sizes its Parquet output. File rotation at a row-group
/// boundary belongs in the writer; this local plan still writes one file per worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParquetOutputPolicy {
    pub target_file_bytes: u64,
    pub target_row_group_rows: usize,
}

impl Default for ParquetOutputPolicy {
    fn default() -> Self {
        Self {
            target_file_bytes: 512 * 1024 * 1024,
            target_row_group_rows: 65_536,
        }
    }
}

/// Point estimate: input rows × selectivity × bytes per output row.
///
/// `selectivity_ppm` is matched rows per million (`990_000` is 99%). This is a
/// planning hint for worker count, not a promise about the finished files.
pub fn estimate_output_bytes(input_rows: u64, selectivity_ppm: u64, bytes_per_row: u64) -> u64 {
    let ppm = selectivity_ppm.min(1_000_000);
    let matched = input_rows.saturating_mul(ppm) / 1_000_000;
    matched.saturating_mul(bytes_per_row)
}

/// Workers to start from an output-size estimate, capped by `max_workers`.
///
/// Advisory. Raising the worker count does not keep a file under
/// `target_file_bytes` when one node or one partition value holds most of the rows.
pub fn workers_for_target_file(
    estimated_bytes: u64,
    target_file_bytes: u64,
    max_workers: usize,
) -> usize {
    let max_workers = max_workers.max(1);
    let target = target_file_bytes.max(1);
    let needed = estimated_bytes.max(1).div_ceil(target) as usize;
    needed.clamp(1, max_workers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_numeric_estimate_fits_five_target_files() {
        let estimated = estimate_output_bytes(99_997_497, 990_000, 24);
        assert_eq!(estimated, 2_375_940_528);
        assert_eq!(workers_for_target_file(estimated, 512 * 1024 * 1024, 16), 5);
        assert_eq!(workers_for_target_file(estimated, 512 * 1024 * 1024, 4), 4);
    }
}
