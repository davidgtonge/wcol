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
pub use task::{config, run_bytes, sort_room, task_bytes, FinaliseError};
pub(crate) use task::{FinaliseAction, FinaliseTask, Input, Rows};
pub use values::ValuesError;

use crate::program::codec::{
    decode_count_bound, decode_schema_inputs, encode_count_bound, encode_schema_inputs, push_u32,
    push_u64,
};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed, ProgramKind, WireError};
use crate::program::stream_program::{plan_header, plan_operator, OP_FINALISE};
use crate::program::types::{
    check_values, AddMultiple, AggExpr, Apply, GroupValue, Operand, ValueOp,
};
use crate::tasks::reduce::program::{decode_target, encode_target, SpillTarget};
use coordinator::{decode_tail, encode_tail, TailProgram};
use wcol_aggregate::CountBound;
use wcol_data::catalog::CatalogColumn;
use wcol_predicate::CmpOp;

#[derive(Clone, Debug, PartialEq)]
pub struct FinaliseProgram {
    /// Streams of frames it reads: at least 1, but rows may come from none (a late read that
    /// picked none), whose tail ends as it opens.
    pub producer_count: u32,
    pub input: FinaliseInput,
    /// Over the rows of the input, or one row per group: keys at columns `0..k`, aggregate
    /// values at `k + i`, and computed values after them.
    pub tail: TailProgram,
}

/// What a finaliser's frames hold, which the planner knows from where they come.
#[derive(Clone, Debug, PartialEq)]
pub enum FinaliseInput {
    /// Partials that may share groups: a gather's scans, or reducers whose COUNT(DISTINCT)s
    /// were partitioned by (group, value).
    Merge(MergeInput),
    /// One reducer's output, every group once and final: each frame's rows go to the tail as
    /// it lands, with no table. A shard export.
    Stream(Groups),
    /// Each producer's row frames, with no groups. Each slot's rows go to the tail as they land.
    Rows(RowsInput),
}

/// What the rows of a row finaliser's frames are.
#[derive(Clone, Debug, PartialEq)]
pub enum RowsInput {
    /// Its rows as they come: a row query's scans', a window task's, or one range's of a range
    /// sort. `sums` are the columns that are integer sums a task before made: `i64`, or exact
    /// decimal text in a batch where one outgrew `i64`. A sort orders them as integers; any
    /// other text is a table's, and orders as bytes whatever it spells.
    Sent { sums: Vec<u32> },
    /// A late read's column groups. Its rows are those `ids` names, in that order, put back
    /// together by their `row_id` column before any step (`GatheredRows::by_id`). `beside` is
    /// one more column group, which the planner holds already: row frames of those rows, with
    /// their row ids, or none.
    ReadBack {
        row_id: u32,
        ids: Vec<i64>,
        beside: Vec<u8>,
    },
}

impl RowsInput {
    /// Rows as they come, no column an integer sum.
    pub const PLAIN: Self = Self::Sent { sums: Vec::new() };
}

/// The partials a table merges, sized to `spill_target` as a reducer's is, spilling when it fills
/// as `partition`'s reducer would. Its groups are whole, so it applies `having` where the reducers
/// before it could not ([`wcol_aggregate::Limit`]).
#[derive(Clone, Debug, PartialEq)]
pub struct MergeInput {
    pub groups: Groups,
    pub spill_target: SpillTarget,
    pub partition: u32,
    pub having: Option<CountBound>,
    pub sort_room: SortRoom,
}

/// How much of the room its groups need, sorted under a limit, a merge's floor holds
/// ([`sort_room`]). The rest comes by grants, and a merge refused one fails, as it cannot spill
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortRoom {
    /// All of it, as planned: the groups the limit keeps then always fit.
    Whole,
    /// At most these bytes: what a host's budget had left, where it is less.
    Bytes(u64),
}

const ROOM_WHOLE: u8 = 0;
const ROOM_BYTES: u8 = 1;

/// Its tag and 8 bytes, zero for the whole: a program its host cuts encodes as long as its
/// planned one, as a spill target does.
fn encode_sort_room(out: &mut Vec<u8>, room: SortRoom) {
    let (tag, bytes) = match room {
        SortRoom::Whole => (ROOM_WHOLE, 0),
        SortRoom::Bytes(bytes) => (ROOM_BYTES, bytes),
    };
    out.push(tag);
    push_u64(out, bytes);
}

fn decode_sort_room(cur: &mut Cursor<'_>) -> Result<SortRoom, Malformed> {
    match (cur.u8()?, cur.u64()?) {
        (ROOM_WHOLE, 0) => Ok(SortRoom::Whole),
        (ROOM_WHOLE, _) => Err(Malformed::Invalid(
            "a sort's whole room with bytes of its own",
        )),
        (ROOM_BYTES, bytes) => Ok(SortRoom::Bytes(bytes)),
        (tag, _) => unknown("sort room", tag),
    }
}

/// The groups that partials hold.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Groups {
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// Values computed for each group from its final values, numbered after the aggregates.
    pub computed: Vec<GroupValue>,
    /// Which of `computed` is the truth that keeps a group, as HAVING does: the final values
    /// drop the rest as they land, before any step.
    pub keep: Option<u32>,
}

/// The version of a finaliser's program, its input's and its tail's bytes.
const FINALISE_WIRE_VERSION: u8 = 15;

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
        ValueOp::AddDays => 17,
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
        17 => ValueOp::AddDays,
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

fn decode_value(cur: &mut Cursor<'_>) -> Result<GroupValue, Malformed> {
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
const READ_BACK: u8 = 3;

pub fn encode_finalise_program(program: &FinaliseProgram) -> Vec<u8> {
    let mut out = plan_header(OP_FINALISE, FINALISE_WIRE_VERSION);
    out.extend_from_slice(&program.producer_count.to_le_bytes());
    encode_input(&mut out, &program.input);
    let tail = encode_tail(&program.tail);
    out.extend_from_slice(&(tail.len() as u32).to_le_bytes());
    out.extend_from_slice(&tail);
    out
}

/// The finaliser program `program` holds; an error for any other program, or a damaged one.
pub fn decode_finalise_program(program: &[u8]) -> Result<FinaliseProgram, WireError> {
    let (op, mut cur) = plan_operator(program)?;
    read_program(op, &mut cur).map_err(|why| ProgramKind::Finalise.malformed(why))
}

fn read_program(op: u8, cur: &mut Cursor<'_>) -> Result<FinaliseProgram, Malformed> {
    if op != OP_FINALISE {
        return Err(Malformed::Invalid("not a finaliser program"));
    }
    cur.version(FINALISE_WIRE_VERSION)?;
    let producer_count = cur.u32()?;
    let input = match cur.u8()? {
        MERGE if producer_count == 0 => return Err(Malformed::Invalid("no producers")),
        MERGE => FinaliseInput::Merge(MergeInput {
            spill_target: decode_target(cur)?,
            partition: cur.u32()?,
            having: decode_count_bound(cur)?,
            sort_room: decode_sort_room(cur)?,
            groups: decode_groups(cur)?,
        }),
        STREAM if producer_count == 1 => FinaliseInput::Stream(decode_groups(cur)?),
        STREAM => {
            return Err(Malformed::Invalid(
                "a streaming finaliser reads one producer",
            ))
        }
        ROWS => FinaliseInput::Rows(RowsInput::Sent {
            sums: cur.list(Cursor::u32)?,
        }),
        READ_BACK => FinaliseInput::Rows(RowsInput::ReadBack {
            row_id: cur.u32()?,
            ids: cur.list(Cursor::i64)?,
            beside: cur.list(Cursor::u8)?,
        }),
        tag => return unknown("finaliser input", tag),
    };
    let tail = decode_tail(cur.bytes()?)?;
    cur.end()?;
    Ok(FinaliseProgram {
        producer_count,
        input,
        tail,
    })
}

fn encode_input(out: &mut Vec<u8>, input: &FinaliseInput) {
    match input {
        FinaliseInput::Merge(merge) => {
            out.push(MERGE);
            encode_target(out, merge.spill_target);
            out.extend_from_slice(&merge.partition.to_le_bytes());
            encode_count_bound(out, merge.having);
            encode_sort_room(out, merge.sort_room);
            encode_groups(out, &merge.groups);
        }
        FinaliseInput::Stream(groups) => {
            out.push(STREAM);
            encode_groups(out, groups);
        }
        FinaliseInput::Rows(RowsInput::Sent { sums }) => {
            out.push(ROWS);
            push_u32(out, sums.len() as u32);
            for column in sums {
                push_u32(out, *column);
            }
        }
        FinaliseInput::Rows(RowsInput::ReadBack {
            row_id,
            ids,
            beside,
        }) => {
            out.push(READ_BACK);
            push_u32(out, *row_id);
            push_u32(out, ids.len() as u32);
            for id in ids {
                push_u64(out, *id as u64);
            }
            push_u32(out, beside.len() as u32);
            out.extend_from_slice(beside);
        }
    }
}

fn encode_groups(out: &mut Vec<u8>, groups: &Groups) {
    encode_schema_inputs(out, &groups.catalog, &groups.group_by, &groups.aggregates);
    out.extend_from_slice(&(groups.computed.len() as u32).to_le_bytes());
    for computed in &groups.computed {
        encode_value(*computed, out);
    }
    match groups.keep {
        Some(at) => {
            out.push(1);
            push_u32(out, at);
        }
        None => out.push(0),
    }
}

fn decode_groups(cur: &mut Cursor<'_>) -> Result<Groups, Malformed> {
    let (catalog, group_by, aggregates) = decode_schema_inputs(cur)?;
    let computed = (0..cur.u32()?)
        .map(|_| decode_value(cur))
        .collect::<Result<Vec<_>, _>>()?;
    if !check_values(&computed, group_by.len(), aggregates.len()) {
        return Err(Malformed::Invalid(
            "a computed value reads no aggregate or key",
        ));
    }
    let keep = cur.option("option's flag", Cursor::u32)?;
    if keep.is_some_and(|at| at as usize >= computed.len()) {
        return Err(Malformed::Invalid(
            "a finaliser keeps groups by no value it computes",
        ));
    }
    Ok(Groups {
        catalog,
        group_by,
        aggregates,
        computed,
        keep,
    })
}

#[cfg(test)]
mod tests;
