//! A hash join's task: one partition of both sides' rows, sent through the hash exchange by
//! their join keys, joined on them, and sent on through a scan's output stage. INNER, LEFT, SEMI
//! or ANTI, on integer and text keys. It holds its build side's rows in memory: past its grant
//! it fails, as it does not spill.
//!
//! Its program is every build's, which the planner writes; its task only the native host's.

pub mod program;
#[cfg(feature = "native")]
mod table;
#[cfg(feature = "native")]
pub mod task;
#[cfg(all(test, feature = "native"))]
mod tests;

pub use program::{
    decode_join_program, encode_join_program, JoinKind, JoinProgram, KeyPair, Renamed,
};
#[cfg(feature = "native")]
pub use task::{least_frame_bytes, task_bytes, JoinAction, JoinTask};
