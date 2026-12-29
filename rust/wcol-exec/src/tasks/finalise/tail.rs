//! The row tail: a finaliser's coordinator steps over its final values, then the sink they
//! name, as direct calls (`wcol-aggregate/docs/one-host.md`, stage 4): the kernels in plan
//! order, writing through the scan task's sink ([`RowSink`]): row frames, Parquet, or, on the
//! coordinator's slot, client JSON.
//!
//! Batches go through the steps as they are pushed: a limit counts its rows across them. A sort,
//! a window and a late read's join, which puts its column groups' rows back together by row id
//! ([`RowsInput::ReadBack`]), need every row at once ([`WholeStep`]). They come first, so the
//! rows are gathered once, when the last has come, and leave a slot's worth at a time
//! ([`Tail::end`]); a rank with a limit drops those past it as they come ([`Tail::cut`]). A
//! window needs only its partitions' rows together, so its rows may come and leave a part at a
//! time ([`split_keys`], [`Tail::send`]). A merge's final values take its leading sort and limit
//! ([`GroupOrder`](super::values::GroupOrder)) and push their rows in one batch; rows come a
//! slot's batches at a time. A stream holds no more than a frame, so its tail may only project.

use std::collections::HashSet;

use crate::kernels::project::ProjectOp;
use crate::kernels::sort::{GatheredRows, RowSortKey, BY_ID_ROW_BYTES, SORT_ROW_BYTES};
use crate::kernels::window::{add_last_windows, cut, shared_partition, window_row_bytes};
use crate::program::types::Window;
use crate::tasks::finalise::coordinator::{export_sink_columns, CoordinatorStep, FinaliseSink};
use crate::tasks::finalise::{FinaliseInput, RowsInput};
use wcol_data::error::WcolResult;
use wcol_data::{OwnedWcolBatch, RowBatchWcsIngress};

use super::task::FinaliseError;
use crate::tasks::row_sink::RowSink;

pub(crate) struct Tail {
    /// The steps over every row at once, before `steps`.
    whole: Vec<WholeStep>,
    steps: Vec<Step>,
    /// The columns the plan says are integer sums ([`RowsInput::Sent`]).
    sums: Vec<u32>,
    pub(crate) sink: RowSink,
    rows: Rows,
    held: Held,
    /// The most a batch of gathered rows holds, but for one row past it.
    batch_bytes: usize,
}

/// What the rows a tail's whole steps wait for take, until they have left.
#[derive(Default)]
struct Held {
    /// What they need at once: each batch's room until it is gathered
    /// ([`OwnedWcolBatch::gather_bytes`]), one column of it twice, as one is when windows put the
    /// rows in order, and [`whole_row_bytes`] a row.
    bytes: usize,
    /// What gathering them copies ([`Tail::copied`]).
    copied: usize,
    /// The dictionaries `bytes` counts, by where their entries are
    /// ([`DictEntries::place`](wcol_data::DictEntries::place)): a slot's batches share one a
    /// row group and column, and the batches held keep each alive.
    counted: HashSet<usize>,
}

/// The rows a tail's whole steps take.
enum Rows {
    /// Those pushed so far.
    Coming(Vec<OwnedWcolBatch>),
    /// All of them, or of their part, the whole steps done: those yet to go on through the
    /// other steps.
    Leaving(GatheredRows),
}

/// A step over every row at once.
enum WholeStep {
    Sort(Vec<RowSortKey>),
    /// Each row with a column for each window.
    Window(Vec<Window>),
    /// The rows `ids` names, in that order: the first step, of rows read back.
    RowsById {
        row_id: u32,
        ids: Vec<i64>,
    },
}

enum Step {
    Project(ProjectOp),
    /// The rows still to skip, and at most how many more to send.
    Limit {
        skip: u64,
        fetch: Option<u64>,
    },
}

/// What `steps` hold for each row besides its columns: one step's order of the rows at a time,
/// and every window's values.
fn whole_row_bytes(steps: &[WholeStep]) -> usize {
    let order = |step: &WholeStep| match step {
        WholeStep::Sort(_) | WholeStep::Window(_) => SORT_ROW_BYTES,
        WholeStep::RowsById { .. } => BY_ID_ROW_BYTES,
    };
    let values = |step: &WholeStep| match step {
        WholeStep::Window(windows) => windows.iter().map(window_row_bytes).sum(),
        WholeStep::Sort(_) | WholeStep::RowsById { .. } => 0,
    };
    steps.iter().map(order).max().unwrap_or(0) + steps.iter().map(values).sum::<usize>()
}

/// The columns that may part what a tail of `steps` holds of `rows`: those alike on them are all
/// its whole steps need together. None where one orders every row, a late read puts each in its
/// place, or there is none.
pub(crate) fn split_keys(rows: &RowsInput, steps: &[CoordinatorStep]) -> Vec<u32> {
    let mut whole = steps
        .iter()
        .filter(|step| matches!(step, CoordinatorStep::Sort(_) | CoordinatorStep::Window(_)));
    match (rows, whole.next(), whole.next()) {
        (RowsInput::Sent { .. }, Some(CoordinatorStep::Window(windows)), None) => {
            shared_partition(windows)
        }
        _ => Vec::new(),
    }
}

/// How many rows come, for each the last cut kept, before the next ([`Tail::cut`]). So a rank
/// holds a slot's rows past four times what its limit keeps, and where that is most of them,
/// its cuts together handle a third more rows than its last one does.
const CUT_AFTER: usize = 3;

impl Tail {
    /// The tail of `steps` over the rows of `input` into `sink`, its row frames each at most a
    /// `slot_bytes` slot. Of a stream it sees a frame's rows at a time: it refuses a sort or a
    /// window, which would hold its whole input, and a limit, which a shard export never takes.
    pub(crate) fn open(
        input: &FinaliseInput,
        steps: &[&CoordinatorStep],
        sink: &FinaliseSink,
        slot_bytes: usize,
    ) -> Result<Self, FinaliseError> {
        let mut tail = Self {
            whole: Vec::new(),
            steps: Vec::with_capacity(steps.len()),
            sums: Vec::new(),
            sink: open_sink(sink, slot_bytes).map_err(FinaliseError::tail)?,
            rows: Rows::Coming(Vec::new()),
            held: Held::default(),
            batch_bytes: slot_bytes,
        };
        match input {
            FinaliseInput::Rows(RowsInput::Sent { sums }) => tail.sums.clone_from(sums),
            FinaliseInput::Rows(RowsInput::ReadBack {
                row_id,
                ids,
                beside,
            }) => {
                tail.whole.push(WholeStep::RowsById {
                    row_id: *row_id,
                    ids: ids.clone(),
                });
                // The column group its plan came with is held, and counted, as the rows read
                // back are.
                if !beside.is_empty() {
                    let mut frames = RowBatchWcsIngress::new();
                    let fed = frames.feed(beside).and_then(|()| frames.finish_feed());
                    fed.map_err(FinaliseError::tail)?;
                    for batch in frames.take_batches() {
                        tail.push(batch)?;
                    }
                }
            }
            FinaliseInput::Merge(_) | FinaliseInput::Stream(_) => {}
        }
        let streams = matches!(input, FinaliseInput::Stream(_));
        for step in steps {
            match step {
                CoordinatorStep::Project(columns) => tail.steps.push(Step::Project(
                    ProjectOp::from_columns(columns.clone()).map_err(FinaliseError::tail)?,
                )),
                CoordinatorStep::Sort(_)
                | CoordinatorStep::Window(_)
                | CoordinatorStep::Limit { .. }
                    if streams =>
                {
                    return Err(FinaliseError::StreamSortsOrLimits);
                }
                // A projection keeps its columns' ids and the rows' order, so it may run after
                // them, as a merge's does; a limit may not.
                CoordinatorStep::Sort(_) | CoordinatorStep::Window(_)
                    if tail.steps.iter().any(|s| matches!(s, Step::Limit { .. })) =>
                {
                    return Err(FinaliseError::tail("a sort or window after a limit"));
                }
                CoordinatorStep::Sort(keys) => {
                    let keys = keys.iter().map(RowSortKey::of).collect::<Result<_, _>>();
                    tail.whole
                        .push(WholeStep::Sort(keys.map_err(FinaliseError::tail)?));
                }
                CoordinatorStep::Window(windows) => {
                    tail.whole.push(WholeStep::Window(windows.clone()));
                }
                CoordinatorStep::Limit { skip, fetch } => tail.steps.push(Step::Limit {
                    skip: *skip,
                    fetch: *fetch,
                }),
            }
        }
        Ok(tail)
    }

    /// Whether rows leave it as they came, as row frames.
    pub(crate) fn passes_on(&self) -> bool {
        self.whole.is_empty()
            && self.steps.is_empty()
            && matches!(self.sink, RowSink::Coordinator(_))
    }

    /// Send on `frames`, whole row frames, if it [passes them on](Self::passes_on).
    pub(crate) fn pass_on(&mut self, frames: Vec<u8>) -> Result<(), FinaliseError> {
        match &mut self.sink {
            RowSink::Coordinator(egress) => egress.push_frames(frames).map_err(FinaliseError::tail),
            _ => Err(FinaliseError::tail(
                "row frames to a sink that decodes them",
            )),
        }
    }

    /// Run `batch` through the steps into the sink, or hold it for the whole ones.
    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) -> Result<(), FinaliseError> {
        if self.whole.is_empty() {
            return self.pass(batch);
        }
        let Rows::Coming(held) = &mut self.rows else {
            return Err(FinaliseError::tail("rows after their end"));
        };
        if batch.row_count() > 0 {
            let Held {
                bytes,
                copied,
                counted,
            } = &mut self.held;
            // Its place in the list, whose room may be twice its length.
            *bytes += 2 * size_of::<OwnedWcolBatch>()
                + batch.gather_bytes(|dictionary| counted.insert(dictionary.place()))
                + batch.row_count() * whole_row_bytes(&self.whole);
            *copied += batch.plain_bytes();
            held.push(batch);
        }
        Ok(())
    }

    /// What the rows its whole steps wait for need at once, for its task to have granted before
    /// it reads on: past its floor, which counts only a slot's rows as they pass.
    pub(crate) fn held(&self) -> usize {
        self.held.bytes
    }

    /// What gathering the rows held copies: a column at a time, each batch's let go once it is, so
    /// [`Self::held`] counts one column twice. But a batch's columns are small, and share the
    /// allocator's pages with those not copied yet, so the process may hold every row twice until
    /// the last goes, and until the allocator gives back what it keeps of them.
    pub(crate) fn copied(&self) -> usize {
        self.held.copied
    }

    /// The rows held, which it holds no more.
    pub(crate) fn take_held(&mut self) -> Vec<OwnedWcolBatch> {
        self.held = Held::default();
        match &mut self.rows {
            Rows::Coming(held) => std::mem::take(held),
            Rows::Leaving(_) => Vec::new(),
        }
    }

    /// Cut the rows held to those a rank's limit keeps, if the first whole step has one, once
    /// [`CUT_AFTER`] times as many have come as the last cut kept. Its task has been granted what
    /// they need at once ([`Self::held`]).
    pub(crate) fn cut(&mut self) -> Result<(), FinaliseError> {
        let (Some(WholeStep::Window(windows)), Rows::Coming(held)) =
            (self.whole.first(), &mut self.rows)
        else {
            return Ok(());
        };
        let Some(window) = windows.iter().find(|window| window.at_most().is_some()) else {
            return Ok(());
        };
        // The last cut's rows are the first batch.
        let Some((kept, rest)) = held.split_first() else {
            return Ok(());
        };
        let came: usize = rest.iter().map(OwnedWcolBatch::row_count).sum();
        if came < CUT_AFTER * kept.row_count() {
            return Ok(());
        }
        let window = window.clone();
        let kept = cut(self.take_held(), &window).map_err(FinaliseError::tail)?;
        self.push(kept)
    }

    /// Run `batch` through the steps after the whole ones into the sink. No step or sink is
    /// given an empty batch.
    fn pass(&mut self, mut batch: OwnedWcolBatch) -> Result<(), FinaliseError> {
        for step in &mut self.steps {
            if batch.row_count() == 0 {
                return Ok(());
            }
            batch = step.take(batch).map_err(FinaliseError::tail)?;
        }
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.sink.push(batch).map_err(FinaliseError::tail)
    }

    /// The rows, or a part of them, have all been pushed: run the whole steps, the first time,
    /// then send their next rows on. Whether all have gone, and the next part's may come: until
    /// they have, send again once the sink's bytes are written, so that it holds a batch of them
    /// at a time.
    pub(crate) fn send(&mut self) -> Result<bool, FinaliseError> {
        if let Rows::Coming(held) = &mut self.rows {
            let held = std::mem::take(held);
            self.rows = Rows::Leaving(self.run_whole(held).map_err(FinaliseError::tail)?);
        }
        let full = self.full();
        if let Rows::Leaving(rows) = &mut self.rows {
            if !full {
                let next = rows.next_batch(self.batch_bytes);
                if let Some(batch) = next.map_err(FinaliseError::tail)? {
                    return self.pass(batch).map(|()| false);
                }
            }
        }
        self.rows = Rows::Coming(Vec::new());
        self.held = Held::default();
        Ok(true)
    }

    /// Whether a limit has all the rows it takes.
    pub(crate) fn full(&self) -> bool {
        let full = |step: &Step| matches!(step, Step::Limit { fetch: Some(0), .. });
        self.steps.iter().any(full)
    }

    /// The rows have all been pushed: [`Self::send`] them, or end the sink's output once all
    /// have gone. Whether it ended.
    pub(crate) fn end(&mut self) -> Result<bool, FinaliseError> {
        if !self.send()? {
            return Ok(false);
        }
        self.close().map(|()| true)
    }

    /// End the sink's output: every row has gone.
    pub(crate) fn close(&mut self) -> Result<(), FinaliseError> {
        self.sink.end().map_err(FinaliseError::tail)
    }

    /// Every row of `held`, the whole steps done.
    fn run_whole(&self, held: Vec<OwnedWcolBatch>) -> WcolResult<GatheredRows> {
        let mut rows = match self.whole.first() {
            // Even with nothing held: every row it names must have been read back.
            Some(WholeStep::RowsById { row_id, ids }) => GatheredRows::by_id(held, *row_id, ids),
            _ => GatheredRows::gather(held, &self.sums),
        }?;
        for step in &self.whole {
            match step {
                WholeStep::Sort(keys) => rows.sort(keys)?,
                WholeStep::Window(windows) => add_last_windows(&mut rows, windows)?,
                WholeStep::RowsById { .. } => {}
            }
        }
        Ok(rows)
    }

    /// [`Self::end`] with nothing written between: for a merge's or a stream's tail, which
    /// takes its rows in one batch or holds none.
    pub(crate) fn end_now(&mut self) -> Result<(), FinaliseError> {
        while !self.end()? {}
        Ok(())
    }
}

fn open_sink(sink: &FinaliseSink, slot_bytes: usize) -> WcolResult<RowSink> {
    match sink {
        FinaliseSink::Rows => Ok(RowSink::rows(slot_bytes)),
        FinaliseSink::Parquet { format, columns } => {
            RowSink::parquet(export_sink_columns(columns), *format)
        }
        #[cfg(feature = "coordinator")]
        FinaliseSink::Json { columns, row_cap } => Ok(RowSink::json(columns.clone(), *row_cap)),
    }
}

impl Step {
    /// The rows of `batch` that go on.
    fn take(&mut self, batch: OwnedWcolBatch) -> WcolResult<OwnedWcolBatch> {
        match self {
            Step::Project(project) => {
                let mut columns = Vec::new();
                project.project(&batch.view_with(&mut columns))
            }
            Step::Limit { skip, fetch } => limit(batch, skip, fetch),
        }
    }
}

/// The rows of `batch` after the first `skip`, at most `fetch` of them, with both counted down
/// by the rows this batch skipped and sent.
fn limit(
    batch: OwnedWcolBatch,
    skip: &mut u64,
    fetch: &mut Option<u64>,
) -> WcolResult<OwnedWcolBatch> {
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

#[cfg(test)]
mod tests;
