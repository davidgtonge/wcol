//! The row tail: a finaliser's coordinator steps over its final values, then the sink they
//! name, as direct calls (`wcol-aggregate/docs/one-host.md`, stage 4): the kernels in plan
//! order, writing through the scan task's sink ([`RowSink`]): row frames, Parquet, or, on the
//! coordinator's slot, client JSON.
//!
//! Batches go through the steps as they are pushed: a limit counts its rows across them, and a
//! sort holds them all until the end. So do a window, and a late read's join, which puts its
//! column groups' rows back together by row id. A merge's final values take its leading sort
//! and limit ([`GroupOrder`](super::values::GroupOrder)) and push their rows in one batch; rows
//! come a slot's batches at a time. A stream holds no more than a frame, so its tail may only
//! project.

use std::collections::HashSet;

use crate::kernels::project::ProjectOp;
use crate::kernels::sort::RowSortKey;
use crate::kernels::sort::{rows_by_id, sort_rows, SORT_ROW_BYTES};
use crate::kernels::window::{window_rows, WINDOW_ROW_BYTES};
use crate::program::types::Window;
use crate::tasks::finalise::coordinator::export_sink_columns;
use crate::tasks::finalise::coordinator::CoordinatorStep;
use wcol_data::{DictionaryValues, OwnedWcolBatch};

use super::task::FinaliseError;
use crate::tasks::row_sink::RowSink;

pub(crate) struct Tail {
    steps: Vec<Step>,
    pub(crate) sink: RowSink,
    /// What the rows a sort or join holds need at once ([`hold_bytes`]), until they go.
    held: usize,
    /// The dictionaries `held` counts, by where their entries are
    /// ([`DictEntries::place`](wcol_data::DictEntries::place)): a slot's batches share one a
    /// row group and column, and the batches held keep each alive.
    counted: HashSet<usize>,
    ending: Ending,
}

/// What holding `batch` until the end adds: the batch, the dictionaries `new` says the
/// batches held do not share, and the two plain copies a sort or a join makes of its rows
/// before it lets them go, with a sort's order of them ([`SORT_ROW_BYTES`]).
fn hold_bytes(batch: &OwnedWcolBatch, new: impl FnMut(&DictionaryValues) -> bool) -> usize {
    batch.heap_bytes_counting(new) + 2 * batch.plain_bytes() + batch.row_count() * SORT_ROW_BYTES
}

/// How far [`Tail::end`] has got.
enum Ending {
    /// Rows are still pushed.
    Open,
    /// The steps before `next` have sent on what they held. `waiting`, the rows the one before
    /// it released, go on through the steps from `next` once there is room to hold them.
    At {
        next: usize,
        waiting: Option<OwnedWcolBatch>,
    },
}

/// Whether [`Tail::end`] has ended the sink's output.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ended {
    Done,
    /// Rows released by a sort or a join wait to go on to a later one, which would hold this
    /// many bytes in all: end again once the task has that room.
    Needs(usize),
}

enum Step {
    Project(ProjectOp),
    /// The rows pushed so far, held until the end.
    Sort {
        keys: Vec<RowSortKey>,
        held: Vec<OwnedWcolBatch>,
    },
    /// The rows pushed so far, held until the end, then each with a column for each window.
    Window {
        windows: Vec<Window>,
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
        let failed = FinaliseError::tail;
        let mut tail = Self {
            steps: Vec::with_capacity(steps.len()),
            sink: RowSink::rows(slot_bytes),
            held: 0,
            counted: HashSet::new(),
            ending: Ending::Open,
        };
        for step in steps {
            match step {
                CoordinatorStep::Project(columns) => tail.steps.push(Step::Project(
                    ProjectOp::from_columns(columns.clone()).map_err(failed)?,
                )),
                CoordinatorStep::Sort(_)
                | CoordinatorStep::Window(_)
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
                CoordinatorStep::Window(windows) => tail.steps.push(Step::Window {
                    windows: windows.clone(),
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
                CoordinatorStep::Keep(_) => {
                    return Err(FinaliseError::tail(
                        "only a merge's final values keep groups",
                    ));
                }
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
        for at in first..self.steps.len() {
            if batch.row_count() == 0 {
                return Ok(());
            }
            let step = &mut self.steps[at];
            if step.holds() {
                let counted = &mut self.counted;
                self.held += step.hold_bytes(&batch, |dictionary| {
                    counted.insert(dictionary.entries.place())
                });
            }
            match step.take(batch).map_err(FinaliseError::tail)? {
                Some(rows) => batch = rows,
                None => return Ok(()),
            }
        }
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.sink.push(batch).map_err(FinaliseError::tail)
    }

    /// The rows have all been pushed: each sort and join, in plan order, sends what it holds
    /// on through the steps after it, then the sink's output ends. Rows bound for a later sort
    /// or join wait first, for room to hold them ([`Ended::Needs`]).
    pub(crate) fn end(&mut self) -> Result<Ended, FinaliseError> {
        let first = match std::mem::replace(&mut self.ending, Ending::Open) {
            Ending::Open => 0,
            Ending::At { next, waiting } => {
                if let Some(rows) = waiting {
                    self.push_from(next, rows)?;
                }
                next
            }
        };
        for at in first..self.steps.len() {
            let rows = match &mut self.steps[at] {
                Step::Sort { held, .. } if held.is_empty() => continue,
                Step::Sort { keys, held } => sort_rows(&std::mem::take(held), keys),
                Step::Window { held, .. } if held.is_empty() => continue,
                Step::Window { windows, held } => window_rows(&std::mem::take(held), windows),
                // Even with nothing held: every row it names must have been read back.
                Step::RowsById { row_id, ids, held } => {
                    rows_by_id(&std::mem::take(held), *row_id, ids)
                }
                Step::Project(_) | Step::Limit { .. } => continue,
            }
            .map_err(FinaliseError::tail)?;
            // The batches it held are gone, and a new dictionary may take a place one had: a
            // later step counts its own anew. `held` keeps what the released ones needed.
            self.counted.clear();
            let next = at + 1;
            if let Some(holder) = self.steps[next..].iter().find(|step| step.holds()) {
                let counted = &self.counted;
                let needs = self.held
                    + holder.hold_bytes(&rows, |dictionary| {
                        !counted.contains(&dictionary.entries.place())
                    });
                self.ending = Ending::At {
                    next,
                    waiting: Some(rows),
                };
                return Ok(Ended::Needs(needs));
            }
            self.push_from(next, rows)?;
        }
        self.ending = Ending::At {
            next: self.steps.len(),
            waiting: None,
        };
        self.sink.end().map_err(FinaliseError::tail)?;
        Ok(Ended::Done)
    }

    /// [`Self::end`] where nothing it holds needs asking for: a merge's or a stream's tail,
    /// which takes its rows in one batch or holds none.
    pub(crate) fn end_now(&mut self) -> Result<(), FinaliseError> {
        while let Ended::Needs(_) = self.end()? {}
        Ok(())
    }
}

impl Step {
    /// Whether it holds its rows until the end.
    fn holds(&self) -> bool {
        matches!(
            self,
            Step::Sort { .. } | Step::Window { .. } | Step::RowsById { .. }
        )
    }

    /// What it holding `batch` until the end adds ([`hold_bytes`]), with a window's values.
    fn hold_bytes(
        &self,
        batch: &OwnedWcolBatch,
        new: impl FnMut(&DictionaryValues) -> bool,
    ) -> usize {
        let values = match self {
            Step::Window { windows, .. } => windows.len() * WINDOW_ROW_BYTES,
            _ => 0,
        };
        hold_bytes(batch, new) + batch.row_count() * values
    }

    /// The rows `batch` passes on, or none while a sort holds them.
    fn take(&mut self, batch: OwnedWcolBatch) -> Result<Option<OwnedWcolBatch>, String> {
        match self {
            Step::Project(project) => {
                let mut columns = Vec::new();
                project
                    .project(&batch.view_with(&mut columns), None)
                    .map(Some)
            }
            Step::Sort { held, .. } | Step::Window { held, .. } | Step::RowsById { held, .. } => {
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
