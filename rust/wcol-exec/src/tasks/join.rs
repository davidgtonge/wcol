//! A hash join's task: one partition of both sides' rows, sent through the hash exchange by
//! their join keys, joined on them, and sent on through a scan's output stage. INNER, outer,
//! SEMI or ANTI, on integer and text keys. It holds its build side's rows in memory: past its grant
//! they spill ([`task`]).

mod chains;
mod keys;
pub mod program;
mod table;
pub mod task;
#[cfg(test)]
mod tests;

pub use program::{
    decode_join_program, encode_join_program, joins_on, JoinKind, JoinProgram, KeyPair, Renamed,
    Side, Sides,
};
pub use task::{task_bytes, JoinAction, JoinTask, RUN_BYTES};
