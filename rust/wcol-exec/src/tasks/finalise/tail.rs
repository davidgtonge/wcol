//! The row tail: a finaliser's coordinator steps over its final values, then the sink they
//! name, as direct calls (`wcol-aggregate/docs/one-host.md`, stage 4): the kernels in plan
//! order, writing through the scan task's sink ([`RowSink`]): row frames, Parquet, or, on the
//! coordinator's slot, client JSON.
//!
//! Batches go through the steps as they are pushed: a limit counts its rows across them, and a
//! sort holds them all until the end. So does a late read's join, which puts its column groups'
//! rows back together by row id. A merge's final values take its leading sort and limit
//! ([`GroupOrder`](super::values::GroupOrder)) and push their rows in one batch; rows come a
//! slot's batches at a time. A stream holds no more than a frame, so its tail may only project.

use crate::kernels::project::ProjectOp;
use crate::kernels::sort::RowSortKey;
use crate::kernels::sort::{rows_by_id, sort_rows};
use crate::tasks::finalise::coordinator::export_sink_columns;
use crate::tasks::finalise::coordinator::CoordinatorStep;
use wcol_data::OwnedWcolBatch;

use super::task::FinaliseError;
use crate::tasks::row_sink::RowSink;

pub(crate) struct Tail {
    steps: Vec<Step>,
    pub(crate) sink: RowSink,
    /// What the rows a sort or join holds need at once ([`hold_bytes`]), until they go.
    held: usize,
}

/// What holding `batch` until the end needs: the batch, its dictionaries included, and the
/// two plain copies a sort or a join makes of its rows before it lets them go.
fn hold_bytes(batch: &OwnedWcolBatch) -> usize {
    batch.heap_bytes() + 2 * batch.plain_bytes()
}

enum Step {
    Project(ProjectOp),
    /// The rows pushed so far, held until the end.
    Sort {
        keys: Vec<RowSortKey>,
        held: Vec<OwnedWcolBatch>,
    },
    /// The rows pushed so far, held until the end, then the rows `ids` names in that order.
    RowsById {
        row_id: u32,
        ids: Vec<i64>,
        held: Vec<OwnedWcolBatch>,
    },
    /// The rows still to skip, and at most how many more to send.
    Limit {
        skip: u64,
        fetch: Option<u64>,
    },
}

impl Tail {
    /// The tail of `steps`, its row frames each at most a `slot_bytes` slot. A `streamed` tail
    /// refuses a sort or a join, which would hold its whole input, and a limit, which a shard
    /// export never takes.
    pub(crate) fn open(
        steps: &[&CoordinatorStep],
        streamed: bool,
        slot_bytes: usize,
    ) -> Result<Self, FinaliseError> {
        let failed = FinaliseError::Tail;
        let mut tail = Self {
            steps: Vec::with_capacity(steps.len()),
            sink: RowSink::rows(slot_bytes),
            held: 0,
        };
        for step in steps {
            match step {
                CoordinatorStep::Project(columns) => tail.steps.push(Step::Project(
                    ProjectOp::from_columns(columns.clone()).map_err(failed)?,
                )),
                CoordinatorStep::Sort(_)
                | CoordinatorStep::Limit { .. }
                | CoordinatorStep::RowsById { .. }
                    if streamed =>
                {
                    return Err(FinaliseError::StreamSortsOrLimits);
                }
                CoordinatorStep::Sort(keys) => tail.steps.push(Step::Sort {
                    keys: keys
                        .iter()
                        .map(RowSortKey::of)
                        .collect::<Result<_, _>>()
                        .map_err(failed)?,
                    held: Vec::new(),
                }),
                CoordinatorStep::RowsById { row_id, ids } => tail.steps.push(Step::RowsById {
                    row_id: *row_id,
                    ids: ids.clone(),
                    held: Vec::new(),
                }),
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
                #[cfg(feature = "coordinator")]
                CoordinatorStep::Json { columns, row_cap } => {
                    tail.sink = RowSink::json(columns.clone(), *row_cap);
                }
            }
        }
        Ok(tail)
    }

    /// Run `batch` through the steps into the sink.
    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) -> Result<(), FinaliseError> {
        self.push_from(0, batch)
    }

    /// What the rows a sort or join holds need at once, for its task to have granted before
    /// it reads on: past its floor, which counts only a slot's rows as they pass.
    pub(crate) fn held(&self) -> usize {
        self.held
    }

    /// Run `batch` through the steps from `first` into the sink, until a sort holds it. No step
    /// or sink is given an empty batch.
    fn push_from(&mut self, first: usize, mut batch: OwnedWcolBatch) -> Result<(), FinaliseError> {
        for step in &mut self.steps[first..] {
            if batch.row_count() == 0 {
                return Ok(());
            }
            if matches!(step, Step::Sort { .. } | Step::RowsById { .. }) {
                self.held += hold_bytes(&batch);
            }
            match step.take(batch).map_err(FinaliseError::Tail)? {
                Some(rows) => batch = rows,
                None => return Ok(()),
            }
        }
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.sink.push(batch).map_err(FinaliseError::Tail)
    }

    /// The rows have all been pushed: each sort and join, in plan order, sends what it holds
    /// on through the steps after it, then the sink's output ends.
    pub(crate) fn end(&mut self) -> Result<(), FinaliseError> {
        for at in 0..self.steps.len() {
            let rows = match &mut self.steps[at] {
                Step::Sort { held, .. } if held.is_empty() => continue,
                Step::Sort { keys, held } => sort_rows(&std::mem::take(held), keys),
                // Even with nothing held: every row it names must have been read back.
                Step::RowsById { row_id, ids, held } => {
                    rows_by_id(&std::mem::take(held), *row_id, ids)
                }
                Step::Project(_) | Step::Limit { .. } => continue,
            }
            .map_err(FinaliseError::Tail)?;
            self.push_from(at + 1, rows)?;
        }
        self.sink.end().map_err(FinaliseError::Tail)
    }
}

impl Step {
    /// The rows `batch` passes on, or none while a sort holds them.
    fn take(&mut self, batch: OwnedWcolBatch) -> Result<Option<OwnedWcolBatch>, String> {
        match self {
            Step::Project(project) => {
                let mut columns = Vec::new();
                project
                    .project(&batch.view_with(&mut columns), None)
                    .map(Some)
            }
            Step::Sort { held, .. } | Step::RowsById { held, .. } => {
                held.push(batch);
                Ok(None)
            }
            Step::Limit { skip, fetch } => limit(batch, skip, fetch).map(Some),
        }
    }
}

/// The rows of `batch` after the first `skip`, at most `fetch` of them, with both counted down
/// by the rows this batch skipped and sent.
fn limit(
    batch: OwnedWcolBatch,
    skip: &mut u64,
    fetch: &mut Option<u64>,
) -> Result<OwnedWcolBatch, String> {
    let n = batch.row_count();
    let start = usize::try_from(*skip).unwrap_or(n).min(n);
    let end = fetch
        .and_then(|fetch| usize::try_from(fetch).ok())
        .map_or(n, |fetch| start.saturating_add(fetch).min(n));
    *skip -= start as u64;
    if let Some(fetch) = fetch {
        *fetch -= (end - start) as u64;
    }
    if (start, end) == (0, n) {
        return Ok(batch);
    }
    let rows: Vec<usize> = (start..end).collect();
    let mut out = OwnedWcolBatch::empty();
    let mut columns = Vec::new();
    out.refill_from(&batch.view_with(&mut columns), &rows)?;
    Ok(out)
}
