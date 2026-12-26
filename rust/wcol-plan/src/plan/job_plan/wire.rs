//! The host's wire: a planning request's bytes in, the planned job's bytes out.

use super::{job_sources, plan_next, JobPlan, PlanRequest};
use crate::plan::execution_graph::{encode_execution_plan_wire, ExecutionPlan};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::iceberg_table::IcebergTable;
use crate::plan::job::Job;
use crate::plan::physical_plan::GroupBytes;
use crate::plan::refusal::bad_input;
use crate::plan::table_files::TableFile;
use std::sync::Arc;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::result_columns::{encode_result_columns, ResultColumn};
use wcol_parquet::Plan;

/// Execution graph wire plus its result-column trailer.
pub fn encode_graph_with_columns(exec: &ExecutionPlan, columns: &[ResultColumn]) -> Vec<u8> {
    let mut out = encode_execution_plan_wire(exec);
    let columns = encode_result_columns(columns);
    out.extend_from_slice(&(columns.len() as u32).to_le_bytes());
    out.extend_from_slice(&columns);
    out
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn push_group_bytes(out: &mut Vec<u8>, groups: GroupBytes) {
    let (kind, bytes) = match groups {
        GroupBytes::Estimate(bytes) => (0, bytes),
        GroupBytes::UpperBound(bytes) => (1, bytes),
    };
    out.push(kind);
    out.extend_from_slice(&bytes.to_le_bytes());
}

/// Host wire: `u8` kind, then
/// - `0` json: `u32` row cap, bytes graph;
/// - `1` parquet: str bucket, str prefix, bytes graph;
/// - `3` model: str name, options, bytes graph;
/// - `4` json step: `u32` row cap, bytes graph (a step, [`JobPlan::StepJson`]);
/// - `5` parquet step: as `1`, its graph a step.
///
/// No kind is `2`: the kinds keep their numbers, which hosts match on.
///
/// Kinds `0`, `1`, `4` and `5` end with the group state's bytes ([`GroupBytes`]), a `u8`, `0` an
/// estimate or `1` an upper bound, then the `u64`: the host uses them to pick where reducers
/// run, and to refuse a query that would not fit.
pub fn encode_job_plan(plan: &JobPlan) -> Vec<u8> {
    let mut out = Vec::new();
    match plan {
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            group_bytes,
        } => {
            out.push(0);
            out.extend_from_slice(&row_cap.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::StepJson {
            exec,
            columns,
            row_cap,
            group_bytes,
        } => {
            out.push(4);
            out.extend_from_slice(&row_cap.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::Parquet {
            exec,
            columns,
            bucket,
            prefix,
            group_bytes,
        }
        | JobPlan::StepParquet {
            exec,
            columns,
            bucket,
            prefix,
            group_bytes,
        } => {
            out.push(if matches!(plan, JobPlan::Parquet { .. }) {
                1
            } else {
                5
            });
            push_bytes(&mut out, bucket.as_bytes());
            push_bytes(&mut out, prefix.as_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::CreateModel {
            exec,
            columns,
            name,
            options,
        } => {
            out.push(3);
            push_bytes(&mut out, name.as_bytes());
            out.extend_from_slice(&options.clusters.to_le_bytes());
            out.extend_from_slice(&options.max_iterations.to_le_bytes());
            out.extend_from_slice(&options.seed.to_le_bytes());
            out.extend_from_slice(&options.tolerance.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
        }
    }
    out
}

/// Host input: `u32` max nodes, `u32` batch rows, bytes job JSON, `u32` footer count, then
/// per footer `u64` file size and bytes footer (each table's in the job's order), then `u32`
/// table count and bytes per table: its Iceberg ones, as
/// `iceberg_table` gave them, then bytes: the table it appends to, as `iceberg_append` gave it,
/// or none. Optional trailing `u32` min
/// bytes per node; a second trailing `u32` is a hash-reducer override (`0` omits).
fn parse_plan_request(input: &[u8]) -> WcolResult<PlanRequest> {
    let mut cur = input;
    let max_nodes = take_u32(&mut cur)?;
    let batch_rows = take_u32(&mut cur)?;
    let job = take_job(&mut cur)?;
    let files = take_footers(&mut cur)?.into_iter().map(TableFile::Parquet);
    let files = files.collect();
    let iceberg = (take_byte_list(&mut cur)?.into_iter())
        .map(IcebergTable::parse)
        .collect::<WcolResult<_>>()?;
    let append = take_bytes(&mut cur)?;
    let append = (!append.is_empty())
        .then(|| AppendTarget::parse(append))
        .transpose()?;
    let min_raw = if cur.is_empty() {
        None
    } else {
        Some(take_u32(&mut cur)?)
    };
    let hash_raw = if cur.is_empty() {
        None
    } else {
        Some(take_u32(&mut cur)?)
    };
    if !cur.is_empty() {
        return Err("trailing bytes after job plan request".into());
    }
    // A zero before a hash-reducer override omits it; alone it is refused, as planning refuses
    // any (`job_config`).
    let min_bytes_per_node = match (min_raw, hash_raw) {
        (None, _) | (Some(0), Some(_)) => None,
        (Some(bytes), _) => Some(u64::from(bytes)),
    };
    Ok(PlanRequest {
        max_nodes,
        batch_rows,
        job,
        files,
        iceberg,
        append,
        min_bytes_per_node,
        hash_reducers: hash_raw.filter(|&count| count > 0),
    })
}

/// Host input: `u32` step count, then each step's root row frames as bytes, in the order the
/// steps ran ([`plan_next`]); then [`parse_plan_request`] input. Output: [`encode_job_plan`].
pub fn plan_job_wire(input: &[u8]) -> WcolResult<Vec<u8>> {
    let mut cur = input;
    let steps = take_byte_list(&mut cur)?;
    Ok(encode_job_plan(&plan_next(
        &parse_plan_request(cur)?,
        &steps,
    )?))
}

/// Host input: `u32` footer count, then per footer `u64` file_size + bytes thrift footer.
/// Page copy reads only the footers, and each file's size places its footer.
pub fn concat_program_wire(input: &[u8]) -> WcolResult<Vec<u8>> {
    let mut cur = input;
    let count = take_u32(&mut cur)? as usize;
    let mut footers = Vec::with_capacity(count.min(FOOTERS_AHEAD));
    for _ in 0..count {
        let file_size = take_u64(&mut cur)?;
        let footer_bytes = take_bytes(&mut cur)?;
        let plan = wcol_parquet::plan_footer(footer_bytes, file_size)
            .map_err(|err| WcolError::from(err).context("footer"))?;
        footers.push(plan);
    }
    crate::plan::parquet_concat::concat_program_from_footers(&footers)
}

/// Host requests' fields: little-endian integers, and bytes after their `u32` length. A request
/// cut short is its host's bug.
fn take<'a>(cur: &mut &'a [u8], len: usize) -> WcolResult<&'a [u8]> {
    if cur.len() < len {
        return Err("plan request is truncated".into());
    }
    let (head, tail) = cur.split_at(len);
    *cur = tail;
    Ok(head)
}

/// A `u32` count, then each one's bytes.
pub(crate) fn take_byte_list<'a>(cur: &mut &'a [u8]) -> WcolResult<Vec<&'a [u8]>> {
    let count = take_u32(cur)?;
    (0..count).map(|_| take_bytes(cur)).collect()
}

/// The most footers room is made for before any is read: a request's count is its host's word,
/// and one cut short, or wrong, must not size the planner's memory.
const FOOTERS_AHEAD: usize = 1024;

/// Objects' footers as a host lists them: their count, then each one's size and footer bytes.
pub(crate) fn take_footers(cur: &mut &[u8]) -> WcolResult<Vec<Arc<Plan>>> {
    let count = take_u32(cur)? as usize;
    let mut footers = Vec::with_capacity(count.min(FOOTERS_AHEAD));
    for _ in 0..count {
        let file_size = take_u64(cur)?;
        let footer = take_bytes(cur)?;
        let plan = wcol_parquet::plan_footer(footer, file_size)
            .map_err(|err| WcolError::from(err).context("parquet footer"))?;
        footers.push(Arc::new(plan));
    }
    Ok(footers)
}

pub(crate) fn take_u64(cur: &mut &[u8]) -> WcolResult<u64> {
    let bytes = take(cur, 8)?;
    Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
}

pub(crate) fn take_u32(cur: &mut &[u8]) -> WcolResult<u32> {
    let bytes = take(cur, 4)?;
    Ok(u32::from_le_bytes(bytes.try_into().expect("4 bytes")))
}

/// A host request's job: the bytes of its JSON.
pub(crate) fn take_job(cur: &mut &[u8]) -> WcolResult<Job> {
    let body = std::str::from_utf8(take_bytes(cur)?).map_err(|_| bad_input("job is not UTF-8"))?;
    Ok(job_sources(body)?.0)
}

pub(crate) fn take_bytes<'a>(cur: &mut &'a [u8]) -> WcolResult<&'a [u8]> {
    let len = take_u32(cur)? as usize;
    take(cur, len)
}
