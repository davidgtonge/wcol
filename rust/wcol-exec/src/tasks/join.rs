//! A hash join's task (`docs/hash-join-plan.md`): one partition of both sides' rows, sent
//! through the hash exchange by their join keys, joined on them, and sent on through a scan's
//! output stage. INNER on one integer key, held in memory; LEFT, SEMI and ANTI, composite
//! and text keys, and spill come later in the plan.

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
