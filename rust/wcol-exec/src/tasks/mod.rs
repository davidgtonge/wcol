//! The stateful tasks the stream pool runs. Each steps from an event to an action over bounded
//! ports, and leaves its computation to kernels.

pub mod finalise;
#[cfg(feature = "kmeans")]
pub mod iterative;
#[cfg(feature = "native")]
pub mod join;
pub(crate) mod output;
pub mod page_copy;
pub mod reduce;
pub(crate) mod row_sink;
pub(crate) mod row_spill;
pub mod scan;
