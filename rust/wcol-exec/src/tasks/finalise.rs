//! The v2 host's finaliser program, `OP_FINALISE_V2` (`wcol-aggregate/docs/v2-host.md`, stage
//! 1 decision 4): v2 frames in, from the reducers or, in a gather, from the scans, or a row
//! query's row frames; the row tail out. Its task (stage 4) is in [`task`], its groups' values in [`values`], and its row tail in
//! [`tail`].
//!
//! The schema inputs are what its frames hold: the reducers' output (see
//! [`crate::tasks::reduce::folded`]) or the scans' partials.

pub mod coordinator;
#[cfg(feature = "coordinator")]
pub mod json;
mod tail;
mod task;
mod values;

pub(crate) use tail::Tail;
pub use task::{config, task_bytes, FinaliseError};
pub(crate) use task::{keep_partials, FinaliseV2, Input, Rows, Streamed};
pub use values::{final_values, ValuesError};

use crate::program::codec::{decode_schema_inputs, encode_schema_inputs};
use crate::program::stream_program::{plan_header, plan_operator, OP_FINALISE_V2};
use crate::program::types::AggExpr;
use coordinator::{decode_coordinator_steps, encode_coordinator_steps, CoordinatorStep};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};

#[derive(Clone, Debug, PartialEq)]
pub struct FinaliseProgram {
    /// Streams of frames it reads: at least 1, but rows may come from none (a late read that
    /// picked none), whose tail ends as it opens.
    pub producer_count: u32,
    pub input: FinaliseInput,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// The row tail over one row per group, keys at columns `0..k` and aggregate values at
    /// `k + i`, as the engine's finaliser sees them.
    pub steps: Vec<CoordinatorStep>,
}

/// What a finaliser's frames hold, which the planner knows from where they come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinaliseInput {
    /// Partials that may share groups: a gather's scans, or reducers whose COUNT(DISTINCT)s
    /// were partitioned by (group, value). A table merges them, sized to the planned group
    /// target `spill_target` as a reducer's is, spilling to the runs of `partition`'s session
    /// (`reducer_spill_session`) when it fills.
    Merge { spill_target: u64, partition: u32 },
    /// One reducer's output, every group once and final: each frame's rows go to the tail as
    /// it lands, with no table. A shard export.
    Stream,
    /// Each producer's row frames, with no groups: a row query's scans, a late read's, or one
    /// range's of a range sort. Each slot's rows go to the tail as they land.
    Rows,
}

const MERGE: u8 = 0;
const STREAM: u8 = 1;
const ROWS: u8 = 2;

pub fn encode_finalise_program(program: &FinaliseProgram) -> Vec<u8> {
    let mut out = plan_header(OP_FINALISE_V2);
    out.extend_from_slice(&program.producer_count.to_le_bytes());
    encode_input(&mut out, program.input);
    encode_schema_inputs(
        &mut out,
        &program.catalog,
        &program.group_by,
        &program.aggregates,
    );
    let steps = encode_coordinator_steps(&program.steps);
    out.extend_from_slice(&(steps.len() as u32).to_le_bytes());
    out.extend_from_slice(&steps);
    out
}

/// The finaliser program `program` holds; an error for any other program, or a damaged one.
pub fn decode_finalise_program(program: &[u8]) -> WcolResult<FinaliseProgram> {
    let (op, mut cur) = plan_operator(program)?;
    if op != OP_FINALISE_V2 {
        return Err(WcolError::from("not a v2 finaliser program"));
    }
    let producer_count = cur.u32()?;
    let input = match cur.u8()? {
        MERGE => FinaliseInput::Merge {
            spill_target: cur.u64()?,
            partition: cur.u32()?,
        },
        STREAM if producer_count == 1 => FinaliseInput::Stream,
        STREAM => {
            return Err(WcolError::from(
                "a streaming v2 finaliser reads one producer",
            ))
        }
        ROWS => FinaliseInput::Rows,
        tag => return Err(WcolError::msg(format!("v2 finaliser input {tag}"))),
    };
    if producer_count == 0 && input != FinaliseInput::Rows {
        return Err(WcolError::from("v2 finaliser has no producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(&mut cur)?;
    let grouped = !(catalog.is_empty() && group_by.is_empty() && aggregates.is_empty());
    if input == FinaliseInput::Rows && grouped {
        return Err(WcolError::from("a v2 row finaliser has no groups"));
    }
    let steps_bytes = cur.u32()? as usize;
    let steps = decode_coordinator_steps(cur.bytes(steps_bytes)?)
        .map_err(|err| WcolError::msg(format!("v2 finaliser steps: {err:?}")))?;
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after v2 finaliser"));
    }
    Ok(FinaliseProgram {
        producer_count,
        input,
        catalog,
        group_by,
        aggregates,
        steps,
    })
}

pub(crate) fn encode_input(out: &mut Vec<u8>, input: FinaliseInput) {
    match input {
        FinaliseInput::Merge {
            spill_target,
            partition,
        } => {
            out.push(MERGE);
            out.extend_from_slice(&spill_target.to_le_bytes());
            out.extend_from_slice(&partition.to_le_bytes());
        }
        FinaliseInput::Stream => out.push(STREAM),
        FinaliseInput::Rows => out.push(ROWS),
    }
}

#[cfg(test)]
mod tests;
