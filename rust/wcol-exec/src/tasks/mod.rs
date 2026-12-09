//! The stateful tasks the stream pool runs. Each steps from an event to an action over bounded
//! ports, and leaves its computation to kernels.

pub mod finalise;
pub mod iterative;
pub(crate) mod page_copy;
pub mod reduce;
pub(crate) mod row_sink;
pub mod scan;
