//! Wire encoding of an execution plan for the TypeScript host, and the decoding of one task's
//! program, which a host runs alone.

use super::*;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::stream_program::{
    plan_operator, OP_FINALISE, OP_HASH_REDUCER, OP_JOIN, OP_SCAN,
};
use wcol_exec::tasks::finalise::decode_finalise_program;
use wcol_exec::tasks::join::decode_join_program;
use wcol_exec::tasks::reduce::program::decode_hash_reducer_program;
use wcol_exec::tasks::scan::program::decode_scan_program;

/// Host wire tag: a footer-only answer, its row frames.
pub(crate) const WIRE_TAG_FOOTER_ROWS: u8 = 0;
/// Host wire tag: an execution graph. Earlier layouts had tags 1 to 6; none is read.
pub(crate) const WIRE_TAG_EXECUTION_GRAPH: u8 = 7;

/// What a host must know of a task to place and wire it, so that it never reads the program's
/// bytes. `tests/fixtures/graph-wire.json` names each kind's byte for the TypeScript decoder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskKind {
    Scan,
    /// Runs on the job's reducers, which may be containers.
    Reducer,
    Join,
    Finaliser,
    /// A finaliser that writes one reducer's final groups as they come, on that reducer's slot.
    ShardExport,
}

impl TaskKind {
    pub fn of(program: &TaskProgram) -> Self {
        match program {
            TaskProgram::Scan(_) => Self::Scan,
            TaskProgram::Reducer(_) => Self::Reducer,
            TaskProgram::Join(_) => Self::Join,
            TaskProgram::Finaliser(finaliser) => match finaliser.input {
                FinaliseInput::Stream(_) => Self::ShardExport,
                FinaliseInput::Merge(_) | FinaliseInput::Rows(_) => Self::Finaliser,
            },
        }
    }

    pub(crate) fn wire_byte(self) -> u8 {
        match self {
            Self::Scan => 0,
            Self::Reducer => 1,
            Self::Join => 2,
            Self::Finaliser => 3,
            Self::ShardExport => 4,
        }
    }
}

/// A count or a byte length, as the wire's `u32`. It cannot truncate: each one is at most the
/// length of the wire it is written into, and a wire reaches a host only through
/// `host_ffi::set_plan_output`, which refuses one over 4 GiB.
fn push_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&(len as u32).to_le_bytes());
}

pub(crate) fn encode_execution_plan_wire(plan: &ExecutionPlan) -> WcolResult<Vec<u8>> {
    match plan {
        ExecutionPlan::Footer(rows) => {
            let mut out = Vec::with_capacity(5 + rows.len());
            out.push(WIRE_TAG_FOOTER_ROWS);
            push_len(&mut out, rows.len());
            out.extend_from_slice(rows);
            Ok(out)
        }
        ExecutionPlan::Graph(graph) => {
            let ExecutionGraph {
                tasks,
                edges,
                root_task_id,
                output,
                // A host in another process leaves them out.
                sent_keys: _,
            } = graph;
            let mut out = vec![WIRE_TAG_EXECUTION_GRAPH];
            push_len(&mut out, tasks.len());
            for task in tasks {
                out.extend_from_slice(&task.id.to_le_bytes());
                out.extend_from_slice(&task.slot.wire().to_le_bytes());
                out.push(TaskKind::of(&task.program).wire_byte());
                out.extend_from_slice(&task.request_count.to_le_bytes());
                out.extend_from_slice(&task.fetched_bytes.to_le_bytes());
                let program = task.program.encode();
                push_len(&mut out, program.len());
                out.extend_from_slice(&program);
                // Run-time work: group (u32::MAX for none), then the task's own unit ids.
                match &task.work {
                    None => out.extend_from_slice(&u32::MAX.to_le_bytes()),
                    Some(work) => {
                        out.extend_from_slice(&work.group.packed().to_le_bytes());
                        push_len(&mut out, work.own_units.len());
                        for unit in &work.own_units {
                            out.extend_from_slice(&unit.to_le_bytes());
                        }
                    }
                }
            }
            push_len(&mut out, edges.len());
            for edge in edges {
                out.extend_from_slice(&edge.from.to_le_bytes());
                out.extend_from_slice(&edge.to.to_le_bytes());
                out.push(edge.transport.wire_byte());
                out.extend_from_slice(&edge.stream.wire().to_le_bytes());
            }
            out.extend_from_slice(&root_task_id.to_le_bytes());
            out.push(match graph.root_output()? {
                RootOutputKind::Rows => 0,
                RootOutputKind::Parquet => 1,
                RootOutputKind::Json => 2,
            });
            encode_output_trailer(&mut out, output.as_ref(), &graph.joined_shards())?;
            Ok(out)
        }
    }
}

/// The task program [`TaskProgram::encode`] encoded as `program`.
pub fn decode_task_program(program: &[u8]) -> WcolResult<TaskProgram> {
    let (op, mut body) = plan_operator(program)?;
    match op {
        OP_SCAN => Ok(TaskProgram::Scan(decode_scan_program(&mut body)?)),
        OP_HASH_REDUCER => Ok(TaskProgram::Reducer(decode_hash_reducer_program(
            &mut body,
        )?)),
        OP_FINALISE => Ok(TaskProgram::Finaliser(decode_finalise_program(program)?)),
        OP_JOIN => Ok(TaskProgram::Join(decode_join_program(&mut body)?)),
        op => Err(WcolError::from(format!("task program operator {op}"))),
    }
}

fn push_wire_str(out: &mut Vec<u8>, text: &str) {
    push_len(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

/// `output`, then the shards `joined` into its one file, if any are.
pub(super) fn encode_output_trailer(
    out: &mut Vec<u8>,
    output: Option<&OutputPlan>,
    joined: &[u32],
) -> WcolResult<()> {
    if let Some(plan) = output {
        out.push(1);
        out.push(match plan.layout {
            crate::plan::output_plan::OutputLayout::SingleFile => 0,
            crate::plan::output_plan::OutputLayout::Partitioned => 1,
            crate::plan::output_plan::OutputLayout::Hive => 2,
        });
        let (bucket, prefix) = plan.destination.prefix()?;
        push_wire_str(out, bucket);
        push_wire_str(out, prefix);
    } else {
        out.push(0);
    }
    out.push(u8::from(!joined.is_empty()));
    if !joined.is_empty() {
        push_len(out, joined.len());
        for id in joined {
            out.extend_from_slice(&id.to_le_bytes());
        }
    }
    Ok(())
}
