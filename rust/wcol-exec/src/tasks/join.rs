//! A hash join's task (`docs/hash-join-plan.md`): one partition of both sides' rows, sent
//! through the hash exchange by their join keys, joined on them, and sent on through a scan's
//! output stage. INNER on one integer key, held in memory; LEFT, SEMI and ANTI, composite
//! and text keys, and spill come later in the plan.

pub mod program;
mod table;
pub mod task;
#[cfg(test)]
mod tests;

pub use program::{decode_join_program, encode_join_program, JoinKind, JoinProgram, KeyPair};
pub use task::{JoinAction, JoinTask};
