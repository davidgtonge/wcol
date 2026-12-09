//! Range exchange: split row batches by sampled global sort boundaries.

mod range_partition;

pub use range_partition::{split_owned_batch, RangePartitionPlan};
pub use wcol_data::OwnedWcolBatch;
pub use wcol_data::{RowBatchWcsEgress, RowBatchWcsIngress};
