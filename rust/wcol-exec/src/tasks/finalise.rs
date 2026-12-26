//! The finaliser program, `OP_FINALISE` (`wcol-aggregate/docs/one-host.md`, stage 1 decision 4):
//! partial frames in, from the reducers or, in a gather, from the scans, or a row query's row
//! frames; the row tail out. Its task (stage 4) is in [`task`], its groups' values in [`values`],
//! and its row tail in [`tail`].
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
pub(crate) use task::Scopes;
pub use task::{config, run_bytes, task_bytes, FinaliseError};
pub(crate) use task::{FinaliseAction, FinaliseTask, Input, Rows};
pub use values::ValuesError;

use crate::program::codec::{
    decode_count_bound, decode_schema_inputs, encode_count_bound, encode_schema_inputs,
};
use crate::program::error::{unknown, Malformed, ProgramKind, WireError};
use crate::program::stream_program::PlanCursor;
use crate::program::stream_program::{plan_header, plan_operator, OP_FINALISE};
use crate::program::types::{
    check_values, AddMultiple, AggExpr, Apply, GroupValue, Operand, ValueOp,
};
use crate::tasks::reduce::program::{decode_target, encode_target, SpillTarget};
use coordinator::{decode_coordinator_steps, encode_coordinator_steps, CoordinatorStep};
use wcol_aggregate::CountBound;
use wcol_data::catalog::CatalogColumn;
use wcol_predicate::CmpOp;

#[derive(Clone, Debug, PartialEq)]
pub struct FinaliseProgram {
    /// Streams of frames it reads: at least 1, but rows may come from none (a late read that
    /// picked none), whose tail ends as it opens.
    pub producer_count: u32,
    pub input: FinaliseInput,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// Values computed for each group from its final values, numbered after the aggregates.
    pub computed: Vec<GroupValue>,
    /// The row tail over one row per group, keys at columns `0..k`, aggregate values at
    /// `k + i`, and computed values after them.
    pub steps: Vec<CoordinatorStep>,
}

/// What a finaliser's frames hold, which the planner knows from where they come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinaliseInput {
    /// Partials that may share groups: a gather's scans, or reducers whose COUNT(DISTINCT)s
    /// were partitioned by (group, value). A table merges them, sized to `spill_target` as a
    /// reducer's is, spilling to the runs of `partition`'s session (`reducer_spill_session`)
    /// when it fills. Its groups are whole, so it applies `having` where the reducers before it
    /// could not ([`wcol_aggregate::Limit`]).
    Merge {
        spill_target: SpillTarget,
        partition: u32,
        having: Option<CountBound>,
    },
    /// One reducer's output, every group once and final: each frame's rows go to the tail as
    /// it lands, with no table. A shard export.
    Stream,
    /// Each producer's row frames, with no groups: a row query's scans, a late read's, or one
    /// range's of a range sort. Each slot's rows go to the tail as they land.
    Rows,
}

const ADD_MULTIPLE: u8 = 0;
const KEY_PLUS: u8 = 1;
const CONSTANT: u8 = 2;
const APPLY: u8 = 3;

/// An [`Apply`]'s operation's tag. A match, so an operation without a tag does not compile.
fn op_tag(op: ValueOp) -> u8 {
    match op {
        ValueOp::Add => 0,
        ValueOp::Sub => 1,
        ValueOp::Mul => 2,
        ValueOp::Div => 3,
        ValueOp::Round => 4,
        ValueOp::And => 5,
        ValueOp::Or => 6,
        ValueOp::Compare(CmpOp::Eq) => 7,
        ValueOp::Compare(CmpOp::NotEq) => 8,
        ValueOp::Compare(CmpOp::Lt) => 9,
        ValueOp::Compare(CmpOp::LtEq) => 10,
        ValueOp::Compare(CmpOp::Gt) => 11,
        ValueOp::Compare(CmpOp::GtEq) => 12,
        ValueOp::NullIf => 13,
        ValueOp::Coalesce => 14,
        ValueOp::RootDiv => 15,
        ValueOp::AddWhole => 16,
    }
}

/// The operation `tag` is [`op_tag`] of.
fn tag_op(tag: u8) -> Option<ValueOp> {
    Some(match tag {
        0 => ValueOp::Add,
        1 => ValueOp::Sub,
        2 => ValueOp::Mul,
        3 => ValueOp::Div,
        4 => ValueOp::Round,
        5 => ValueOp::And,
        6 => ValueOp::Or,
        7 => ValueOp::Compare(CmpOp::Eq),
        8 => ValueOp::Compare(CmpOp::NotEq),
        9 => ValueOp::Compare(CmpOp::Lt),
        10 => ValueOp::Compare(CmpOp::LtEq),
        11 => ValueOp::Compare(CmpOp::Gt),
        12 => ValueOp::Compare(CmpOp::GtEq),
        13 => ValueOp::NullIf,
        14 => ValueOp::Coalesce,
        15 => ValueOp::RootDiv,
        16 => ValueOp::AddWhole,
        _ => return None,
    })
}

fn encode_value(value: GroupValue, out: &mut Vec<u8>) {
    let (tag, a, b, c) = match value {
        GroupValue::AddMultiple(AddMultiple {
            base,
            times,
            factor,
        }) => (ADD_MULTIPLE, base, times, factor),
        GroupValue::KeyPlus { key, delta } => (KEY_PLUS, key, 0, delta),
        GroupValue::Constant(value) => (CONSTANT, 0, 0, value),
        GroupValue::Apply(Apply { op, left, right }) => {
            out.extend([APPLY, op_tag(op)]);
            for operand in [left, right] {
                let (kind, value) = match operand {
                    Operand::Key(at) => (0, u64::from(at)),
                    Operand::Aggregate(at) => (1, u64::from(at)),
                    Operand::Computed(at) => (2, u64::from(at)),
                    Operand::Int(value) => (3, value as u64),
                    Operand::Float(bits) => (4, bits),
                };
                out.push(kind);
                out.extend_from_slice(&value.to_le_bytes());
            }
            return;
        }
    };
    out.push(tag);
    out.extend_from_slice(&a.to_le_bytes());
    out.extend_from_slice(&b.to_le_bytes());
    out.extend_from_slice(&c.to_le_bytes());
}

fn decode_value(cur: &mut PlanCursor<'_>) -> Result<GroupValue, Malformed> {
    let tag = cur.u8()?;
    if tag == APPLY {
        let tag = cur.u8()?;
        let what = "operation of a computed value";
        let op = tag_op(tag).ok_or(Malformed::UnknownTag { what, tag })?;
        let mut operand = || {
            let (kind, value) = (cur.u8()?, cur.u64()?);
            let past = Malformed::Invalid("a computed value's operand past 32 bits");
            let at = || u32::try_from(value).map_err(|_| past);
            Ok(match kind {
                0 => Operand::Key(at()?),
                1 => Operand::Aggregate(at()?),
                2 => Operand::Computed(at()?),
                3 => Operand::Int(value as i64),
                4 => Operand::Float(value),
                kind => return unknown("operand of a computed value", kind),
            })
        };
        let (left, right) = (operand()?, operand()?);
        return Ok(GroupValue::Apply(Apply { op, left, right }));
    }
    let (a, b, c) = (cur.u32()?, cur.u32()?, cur.i64()?);
    match tag {
        ADD_MULTIPLE => Ok(GroupValue::AddMultiple(AddMultiple {
            base: a,
            times: b,
            factor: c,
        })),
        KEY_PLUS => Ok(GroupValue::KeyPlus { key: a, delta: c }),
        CONSTANT => Ok(GroupValue::Constant(c)),
        tag => unknown("computed value", tag),
    }
}

const MERGE: u8 = 0;
const STREAM: u8 = 1;
const ROWS: u8 = 2;

pub fn encode_finalise_program(program: &FinaliseProgram) -> Vec<u8> {
    let mut out = plan_header(OP_FINALISE);
    out.extend_from_slice(&program.producer_count.to_le_bytes());
    encode_input(&mut out, program.input);
    encode_schema_inputs(
        &mut out,
        &program.catalog,
        &program.group_by,
        &program.aggregates,
    );
    out.extend_from_slice(&(program.computed.len() as u32).to_le_bytes());
    for computed in &program.computed {
        encode_value(*computed, &mut out);
    }
    let steps = encode_coordinator_steps(&program.steps);
    out.extend_from_slice(&(steps.len() as u32).to_le_bytes());
    out.extend_from_slice(&steps);
    out
}

/// The finaliser program `program` holds; an error for any other program, or a damaged one.
pub fn decode_finalise_program(program: &[u8]) -> Result<FinaliseProgram, WireError> {
    let (op, mut cur) = plan_operator(program)?;
    read_program(op, &mut cur).map_err(|why| ProgramKind::Finalise.malformed(why))
}

fn read_program(op: u8, cur: &mut PlanCursor<'_>) -> Result<FinaliseProgram, Malformed> {
    if op != OP_FINALISE {
        return Err(Malformed::Invalid("not a finaliser program"));
    }
    let producer_count = cur.u32()?;
    let input = match cur.u8()? {
        MERGE => FinaliseInput::Merge {
            spill_target: decode_target(cur)?,
            partition: cur.u32()?,
            having: decode_count_bound(cur)?,
        },
        STREAM if producer_count == 1 => FinaliseInput::Stream,
        STREAM => {
            return Err(Malformed::Invalid(
                "a streaming finaliser reads one producer",
            ))
        }
        ROWS => FinaliseInput::Rows,
        tag => return unknown("finaliser input", tag),
    };
    if producer_count == 0 && input != FinaliseInput::Rows {
        return Err(Malformed::Invalid("no producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(cur)?;
    let computed = (0..cur.u32()?)
        .map(|_| decode_value(cur))
        .collect::<Result<Vec<_>, _>>()?;
    if !check_values(&computed, group_by.len(), aggregates.len()) {
        return Err(Malformed::Invalid(
            "a computed value reads no aggregate or key",
        ));
    }
    let grouped = !(catalog.is_empty() && group_by.is_empty() && aggregates.is_empty());
    if input == FinaliseInput::Rows && grouped {
        return Err(Malformed::Invalid("a row finaliser has no groups"));
    }
    let steps_bytes = cur.u32()? as usize;
    let steps = decode_coordinator_steps(cur.bytes(steps_bytes)?)?;
    cur.end()?;
    Ok(FinaliseProgram {
        producer_count,
        input,
        catalog,
        group_by,
        aggregates,
        computed,
        steps,
    })
}

pub(crate) fn encode_input(out: &mut Vec<u8>, input: FinaliseInput) {
    match input {
        FinaliseInput::Merge {
            spill_target,
            partition,
            having,
        } => {
            out.push(MERGE);
            encode_target(out, spill_target);
            out.extend_from_slice(&partition.to_le_bytes());
            encode_count_bound(out, having);
        }
        FinaliseInput::Stream => out.push(STREAM),
        FinaliseInput::Rows => out.push(ROWS),
    }
}

#[cfg(test)]
mod tests;
