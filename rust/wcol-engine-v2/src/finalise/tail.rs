//! The row tail: a finaliser's coordinator steps over its final values, then the sink they
//! name, as direct calls (`wcol-reducer-v2/docs/v2-host.md`, stage 4). The engine runs the
//! same steps as an operator graph (`open_coordinator_graph`); the tail calls the same kernels
//! in plan order and writes through the scan task's sink ([`RowSink`]), so its bytes are the
//! engine's.
//!
//! A merge pushes every group in one batch, so a sort or limit sees them all. A stream pushes
//! a frame's groups at a time, so it may only project, as the engine's shard export.

use wcol_engine::for_v2::ir::SortKey;
use wcol_engine::for_v2::program::{to_ir, CoordinatorStep};
use wcol_engine::for_v2::rows::{export_sink_columns, sort_rows, ProjectOp};
use wcol_engine::for_v2::stream::OwnedWcolBatch;

use super::task::FinaliseError;
use crate::row_sink::RowSink;

pub(crate) struct Tail {
    steps: Vec<Step>,
    pub(crate) sink: RowSink,
}

enum Step {
    Project(ProjectOp),
    Sort(Vec<SortKey>),
    Limit { skip: u64, fetch: Option<u64> },
}

impl Tail {
    /// The tail of `steps`. A `streamed` tail sees a frame's groups at a time, so it refuses a
    /// sort or limit.
    pub(crate) fn open(steps: &[CoordinatorStep], streamed: bool) -> Result<Self, FinaliseError> {
        let failed = FinaliseError::Tail;
        let mut tail = Self {
            steps: Vec::with_capacity(steps.len()),
            sink: RowSink::rows(),
        };
        for step in steps {
            match step {
                CoordinatorStep::Project(columns) => tail.steps.push(Step::Project(
                    ProjectOp::from_columns(columns.clone()).map_err(failed)?,
                )),
                CoordinatorStep::Sort(_) | CoordinatorStep::Limit { .. } if streamed => {
                    return Err(FinaliseError::StreamSortsOrLimits);
                }
                CoordinatorStep::Sort(keys) => tail.steps.push(Step::Sort(
                    keys.iter()
                        .map(to_ir::sort_key)
                        .collect::<Result<_, _>>()
                        .map_err(failed)?,
                )),
                CoordinatorStep::Limit { skip, fetch } => tail.steps.push(Step::Limit {
                    skip: *skip,
                    fetch: *fetch,
                }),
                CoordinatorStep::Parquet {
                    target_row_group_rows,
                    columns,
                } => {
                    tail.sink =
                        RowSink::parquet(export_sink_columns(columns), *target_row_group_rows)
                            .map_err(failed)?;
                }
            }
        }
        Ok(tail)
    }

    /// Run `batch` through the steps into the sink. No rows reach the sink as nothing, as the
    /// engine's operators pass on no empty batch.
    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) -> Result<(), FinaliseError> {
        let batch = self
            .steps
            .iter()
            .try_fold(batch, |batch, step| match batch.row_count() {
                0 => Ok(batch),
                _ => run(step, batch),
            })
            .map_err(FinaliseError::Tail)?;
        match batch.row_count() {
            0 => Ok(()),
            _ => self.sink.push(batch).map_err(FinaliseError::Tail),
        }
    }

    /// The rows have all been pushed: end the sink's output.
    pub(crate) fn end(&mut self) -> Result<(), FinaliseError> {
        self.sink.end().map_err(FinaliseError::Tail)
    }
}

fn run(step: &Step, batch: OwnedWcolBatch) -> Result<OwnedWcolBatch, String> {
    match step {
        Step::Project(project) => {
            let mut columns = Vec::new();
            project.project(&batch.view_with(&mut columns), None)
        }
        Step::Sort(keys) => sort_rows(std::slice::from_ref(&batch), keys),
        Step::Limit { skip, fetch } => limit(batch, *skip, *fetch),
    }
}

/// The rows of `batch` after the first `skip`, at most `fetch` of them.
fn limit(batch: OwnedWcolBatch, skip: u64, fetch: Option<u64>) -> Result<OwnedWcolBatch, String> {
    let n = batch.row_count();
    let start = usize::try_from(skip).unwrap_or(n).min(n);
    let end = fetch
        .and_then(|fetch| usize::try_from(fetch).ok())
        .map_or(n, |fetch| start.saturating_add(fetch).min(n));
    if (start, end) == (0, n) {
        return Ok(batch);
    }
    let rows: Vec<usize> = (start..end).collect();
    let mut out = OwnedWcolBatch::empty();
    let mut columns = Vec::new();
    out.append_rows_from(&batch.view_with(&mut columns), &rows)?;
    Ok(out)
}
