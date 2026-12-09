//! Range exchange: split row batches by sampled global sort boundaries.

mod range_partition;

pub use crate::exec::operators::{RowBatchWcsEgress, RowBatchWcsIngress};
pub use crate::stream::OwnedWcolBatch;
pub use range_partition::{split_owned_batch, RangePartitionPlan};
