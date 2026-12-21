//! Wire encoding of an execution plan: for the TypeScript host, and for the native host's
//! processes, which decode the plan their coordinator planned.

use super::*;
use crate::plan::output_plan::{OutputDestination, OutputFormat, OutputLayout};
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::stream_program::{
    plan_operator, PlanCursor, OP_FINALISE, OP_HASH_REDUCER, OP_JOIN, OP_SCAN,
};
use wcol_exec::tasks::finalise::decode_finalise_program;
use wcol_exec::tasks::join::decode_join_program;
use wcol_exec::tasks::reduce::program::decode_hash_reducer_program;
use wcol_exec::tasks::scan::program::decode_scan_program;

/// Host wire tag: execution graph v1 (replaces legacy dispatch tags 1–3).
pub const WIRE_TAG_EXECUTION_GRAPH_V1: u8 = 4;
/// Same body as v1, plus a partition id on every edge.
pub const WIRE_TAG_EXECUTION_GRAPH_V2: u8 = 5;
/// V2 body plus output plan and finaliser trailer.
pub const WIRE_TAG_EXECUTION_GRAPH_V3: u8 = 6;
/// Host wire tag: a footer-only answer, its row frames.
pub const WIRE_TAG_FOOTER_ROWS: u8 = 0;

pub fn encode_execution_plan_wire(plan: &ExecutionPlan) -> Vec<u8> {
    match plan {
        ExecutionPlan::Footer(rows) => {
            let mut out = Vec::with_capacity(5 + rows.len());
            out.push(WIRE_TAG_FOOTER_ROWS);
            out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
            out.extend_from_slice(rows);
            out
        }
        ExecutionPlan::Graph {
            tasks,
            edges,
            root_task_id,
            root_output,
            output,
            finalizer,
        } => {
            let partitioned = edges.iter().any(|edge| edge.partition != WHOLE_STREAM);
            let use_v3 = output.is_some() || !matches!(finalizer, OutputFinalizer::None);
            let mut out = Vec::new();
            out.push(if use_v3 {
                WIRE_TAG_EXECUTION_GRAPH_V3
            } else if partitioned {
                WIRE_TAG_EXECUTION_GRAPH_V2
            } else {
                WIRE_TAG_EXECUTION_GRAPH_V1
            });
            out.extend_from_slice(&(tasks.len() as u32).to_le_bytes());
            for task in tasks {
                out.extend_from_slice(&task.id.to_le_bytes());
                out.extend_from_slice(&task.slot.0.to_le_bytes());
                out.extend_from_slice(&task.request_count.to_le_bytes());
                out.extend_from_slice(&task.fetched_bytes.to_le_bytes());
                let program = task.program.encode();
                out.extend_from_slice(&(program.len() as u32).to_le_bytes());
                out.extend_from_slice(&program);
                // Run-time work: group (u32::MAX for none), then the task's own unit ids.
                match &task.work {
                    None => out.extend_from_slice(&u32::MAX.to_le_bytes()),
                    Some(work) => {
                        out.extend_from_slice(&work.group.to_le_bytes());
                        out.extend_from_slice(&(work.own_units.len() as u32).to_le_bytes());
                        for unit in &work.own_units {
                            out.extend_from_slice(&unit.to_le_bytes());
                        }
                    }
                }
            }
            out.extend_from_slice(&(edges.len() as u32).to_le_bytes());
            for edge in edges {
                out.extend_from_slice(&edge.from.to_le_bytes());
                out.extend_from_slice(&edge.to.to_le_bytes());
                out.push(edge.transport.wire_byte());
                if partitioned || use_v3 {
                    out.extend_from_slice(&edge.partition.to_le_bytes());
                }
            }
            out.extend_from_slice(&root_task_id.to_le_bytes());
            out.push(match root_output {
                RootOutputKind::Rows => 0,
                RootOutputKind::Parquet => 1,
                RootOutputKind::Json => 2,
            });
            if use_v3 {
                encode_output_trailer(&mut out, output.as_ref(), finalizer);
            }
            out
        }
    }
}

/// The plan [`encode_execution_plan_wire`] encoded as `wire`: what a host that did not plan the
/// job runs.
pub fn decode_execution_plan_wire(wire: &[u8]) -> Result<ExecutionPlan, String> {
    let mut cur = PlanCursor::new(wire);
    let plan = decode_plan(&mut cur).map_err(|err| format!("execution plan: {err}"))?;
    if !cur.exhausted() {
        return Err("execution plan: trailing bytes".into());
    }
    Ok(plan)
}

fn decode_plan(cur: &mut PlanCursor<'_>) -> WcolResult<ExecutionPlan> {
    let (partitioned, trailer) = match cur.u8()? {
        WIRE_TAG_FOOTER_ROWS => {
            let len = cur.u32()? as usize;
            return Ok(ExecutionPlan::Footer(cur.bytes(len)?.to_vec()));
        }
        WIRE_TAG_EXECUTION_GRAPH_V1 => (false, false),
        WIRE_TAG_EXECUTION_GRAPH_V2 => (true, false),
        WIRE_TAG_EXECUTION_GRAPH_V3 => (true, true),
        tag => return Err(WcolError::from(format!("wire tag {tag}"))),
    };
    let tasks = cur.list(decode_task)?;
    let edges = cur.list(|cur| decode_edge(cur, partitioned))?;
    let root_task_id = cur.u32()?;
    let root_output = match cur.u8()? {
        0 => RootOutputKind::Rows,
        1 => RootOutputKind::Parquet,
        2 => RootOutputKind::Json,
        kind => return Err(WcolError::from(format!("root output {kind}"))),
    };
    let (output, finalizer) = if trailer {
        decode_output_trailer(cur)?
    } else {
        (None, OutputFinalizer::None)
    };
    Ok(ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        root_output,
        output,
        finalizer,
    })
}

fn decode_task(cur: &mut PlanCursor<'_>) -> WcolResult<ExecutionTask> {
    let id = cur.u32()?;
    let slot = SlotId(cur.u32()?);
    let request_count = cur.u32()?;
    let fetched_bytes = cur.u64()?;
    let len = cur.u32()? as usize;
    let program = decode_task_program(cur.bytes(len)?)?;
    let work = match cur.u32()? {
        u32::MAX => None,
        group => Some(TaskWork {
            group,
            own_units: cur.list(|cur| cur.u32())?,
        }),
    };
    Ok(ExecutionTask {
        id,
        slot,
        program,
        request_count,
        fetched_bytes,
        work,
    })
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

fn decode_edge(cur: &mut PlanCursor<'_>, partitioned: bool) -> WcolResult<ExecutionEdge> {
    let from = cur.u32()?;
    let to = cur.u32()?;
    let transport = match cur.u8()? {
        0 => EdgeTransport::InProcess,
        1 => EdgeTransport::DoRpcWcs,
        2 => EdgeTransport::DoFetchWcs,
        3 => EdgeTransport::Colocated,
        4 => EdgeTransport::Thread,
        byte => return Err(WcolError::from(format!("edge transport {byte}"))),
    };
    let partition = if partitioned {
        cur.u32()?
    } else {
        WHOLE_STREAM
    };
    Ok(ExecutionEdge {
        from,
        to,
        transport,
        partition,
    })
}

fn decode_output_trailer(
    cur: &mut PlanCursor<'_>,
) -> WcolResult<(Option<OutputPlan>, OutputFinalizer)> {
    let output = match cur.u8()? {
        0 => None,
        1 => Some(decode_output_plan(cur)?),
        tag => return Err(WcolError::from(format!("output plan tag {tag}"))),
    };
    let finalizer = match cur.u8()? {
        0 => OutputFinalizer::None,
        1 => OutputFinalizer::ConcatParquet {
            partition_order: cur.list(|cur| cur.u32())?,
        },
        2 => OutputFinalizer::ConcatJson {
            partition_order: cur.list(|cur| cur.u32())?,
        },
        tag => return Err(WcolError::from(format!("output finaliser {tag}"))),
    };
    Ok((output, finalizer))
}

fn decode_output_plan(cur: &mut PlanCursor<'_>) -> WcolResult<OutputPlan> {
    let format = match cur.u8()? {
        0 => OutputFormat::Json,
        1 => OutputFormat::Parquet,
        tag => return Err(WcolError::from(format!("output format {tag}"))),
    };
    let layout = match cur.u8()? {
        0 => OutputLayout::SingleFile,
        1 => OutputLayout::Partitioned,
        2 => OutputLayout::Hive,
        tag => return Err(WcolError::from(format!("output layout {tag}"))),
    };
    let bucket = cur.str()?.to_owned();
    let prefix = cur.str()?.to_owned();
    let object_key = match cur.u8()? {
        0 => None,
        1 => Some(cur.str()?.to_owned()),
        tag => return Err(WcolError::from(format!("object key tag {tag}"))),
    };
    Ok(OutputPlan {
        format,
        destination: OutputDestination {
            bucket,
            prefix,
            object_key,
        },
        layout,
    })
}

pub(super) fn push_wire_str(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
}

pub(super) fn encode_output_trailer(
    out: &mut Vec<u8>,
    output: Option<&OutputPlan>,
    finalizer: &OutputFinalizer,
) {
    if let Some(plan) = output {
        out.push(1);
        out.push(match plan.format {
            crate::plan::output_plan::OutputFormat::Json => 0,
            crate::plan::output_plan::OutputFormat::Parquet => 1,
        });
        out.push(match plan.layout {
            crate::plan::output_plan::OutputLayout::SingleFile => 0,
            crate::plan::output_plan::OutputLayout::Partitioned => 1,
            crate::plan::output_plan::OutputLayout::Hive => 2,
        });
        push_wire_str(out, &plan.destination.bucket);
        push_wire_str(out, &plan.destination.prefix);
        if let Some(key) = &plan.destination.object_key {
            out.push(1);
            push_wire_str(out, key);
        } else {
            out.push(0);
        }
    } else {
        out.push(0);
    }
    match finalizer {
        OutputFinalizer::None => out.push(0),
        OutputFinalizer::ConcatParquet { partition_order } => {
            out.push(1);
            out.extend_from_slice(&(partition_order.len() as u32).to_le_bytes());
            for id in partition_order {
                out.extend_from_slice(&id.to_le_bytes());
            }
        }
        OutputFinalizer::ConcatJson { partition_order } => {
            out.push(2);
            out.extend_from_slice(&(partition_order.len() as u32).to_le_bytes());
            for id in partition_order {
                out.extend_from_slice(&id.to_le_bytes());
            }
        }
    }
}
