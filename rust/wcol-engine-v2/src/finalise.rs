//! The v2 host's finaliser program, `OP_FINALISE_V2` (`wcol-reducer-v2/docs/v2-host.md`, stage
//! 1 decision 4): v2 frames in, from the reducers or, in a gather, from the scans; the row tail
//! out. Its task is stage 4.
//!
//! The schema inputs are what its frames hold: the reducers' output (see
//! [`crate::reducer_v2::folded`]) or the scans' partials. Its table is sized at open, not
//! planned.

use wcol_engine::for_v2::error::{WcolError, WcolResult};
use wcol_engine::for_v2::graph::plan_operator;
use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::{
    decode_coordinator_steps, decode_schema_inputs, encode_coordinator_steps, encode_schema_inputs,
    plan_header, AggExpr, CoordinatorStep, OP_FINALISE_V2,
};

#[derive(Clone, Debug)]
pub struct FinaliseProgram {
    /// Streams of frames it reads, at least 1.
    pub producer_count: u32,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// The row tail over one row per group, keys at columns `0..k` and aggregate values at
    /// `k + i`, as the engine's finaliser sees them.
    pub steps: Vec<CoordinatorStep>,
}

pub fn encode_finalise_program(program: &FinaliseProgram) -> Vec<u8> {
    let mut out = plan_header(OP_FINALISE_V2);
    out.extend_from_slice(&program.producer_count.to_le_bytes());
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
    if producer_count == 0 {
        return Err(WcolError::from("v2 finaliser has no producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(&mut cur)?;
    let steps_bytes = cur.u32()? as usize;
    let steps = decode_coordinator_steps(cur.bytes(steps_bytes)?)
        .map_err(|err| WcolError::msg(format!("v2 finaliser steps: {err:?}")))?;
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after v2 finaliser"));
    }
    Ok(FinaliseProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        steps,
    })
}

#[cfg(test)]
mod tests;
