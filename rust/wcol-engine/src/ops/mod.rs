//! Query operators: logical WCOL in, logical WCOL out.

pub use project::ProjectOp;
pub use topk::TopKOp;

pub mod exchange;
pub mod iterative;
pub mod project;
pub mod query;
pub mod sort;
pub mod topk;

pub use exchange::{split_owned_batch, RangePartitionPlan, RowBatchWcsEgress, RowBatchWcsIngress};
