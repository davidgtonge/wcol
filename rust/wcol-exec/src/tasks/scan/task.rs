//! The scan task (`docs/scan-task.md`): the scanner's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;
use std::mem;

use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::program::compute::{ColumnExpr, Computed};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_data::{emptied_views, WcolBatch, WcolColumn};
use wcol_predicate::Predicate;

#[cfg(feature = "native")]
use super::held::HeldTable;
use super::input::Input;
use super::program::{ScanOutput, ScanProgram};
use super::source::Next;
use super::timings::{since, tick, Timings};
pub use crate::tasks::output::Written;
use crate::tasks::output::{
    combine, compute_and_filter, with_computed, with_computed_again, OpenError, Output, Sizes,
    TaskFilter,
};
use crate::tasks::reduce::Unsupported;
use crate::transport::port_budget::{port_bytes, OUTPUT_SLOTS};
use crate::transport::spill::{Grant, GrowPlan};
use wcol_parquet::{Fusion, Listed};

use fusion::{bound_column, bound_slot, rows_named, split_fusion};
pub use memory::{listed_bytes, task_bytes};

/// What the task needs of its host. The Parquet concat's page copy asks the same of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Read `length` bytes of `source` at `offset` into the read's own buffer
    /// ([`ScanTask::read_room`] or [`ScanTask::lend_read`]), or answer a claim from
    /// `CLAIM_SOURCE` with [`ScanTask::answer_claim`]. The task offers each read once.
    Read {
        ticket: u32,
        source: u16,
        offset: u64,
        length: u32,
    },
    /// Bytes wait for `port`: take them with [`ScanTask::write`].
    Write { port: u32 },
    /// The task did work and can do more.
    Progress,
    /// Nothing can be done until a read the host holds completes.
    Wait,
    /// Nothing can be done until the host answers the growth the task asks for
    /// ([`ScanTask::growth`]) with [`ScanTask::grown`].
    Grow,
    /// Every byte the task sends has been taken.
    Finished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanTaskError {
    /// A combine that cannot run: its schema, or a combiner its budget or slots cannot hold.
    Combine(Unsupported),
    /// The program cannot open: its filter, its top-k or its source.
    Open(WcolError),
    /// The scan failed: a read, the scanner, or the output.
    Scan(WcolError),
}

impl ScanTaskError {
    pub(crate) fn open(error: impl Into<WcolError>) -> Self {
        Self::Open(error.into())
    }

    /// An output stage that cannot open, or whose floor is past memory.
    pub(crate) fn output(error: OpenError) -> Self {
        match error {
            OpenError::Combine(why) => Self::Combine(why),
            OpenError::Rows(why) | OpenError::Floor(why) => Self::Open(why),
        }
    }

    fn scan(error: impl Into<WcolError>) -> Self {
        Self::Scan(error.into())
    }

    /// A floor past what `usize` counts, `what` says whose: its sizes are a valid plan's and
    /// its files', as a footer's string budget or a LIMIT, so it is WCOL's limit, not a bug.
    pub(crate) fn past_memory(what: &'static str) -> Self {
        Self::Open(WcolError::new(ErrorClass::Refused, what))
    }
}

/// A combine the planner let through is its bug, unless the allocator refused the combiner or
/// its sizes pass what the machine counts ([`Unsupported::class`]).
impl From<ScanTaskError> for WcolError {
    fn from(error: ScanTaskError) -> Self {
        let message = error.to_string();
        match error {
            ScanTaskError::Combine(why) => WcolError::new(why.class(), message),
            ScanTaskError::Open(why) | ScanTaskError::Scan(why) => why.saying(message),
        }
    }
}

impl fmt::Display for ScanTaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Combine(why) => write!(f, "the scan task cannot combine: {why}"),
            Self::Open(why) => write!(f, "the scan task cannot open: {why}"),
            Self::Scan(why) => write!(f, "the scan task failed: {why}"),
        }
    }
}

impl std::error::Error for ScanTaskError {}

pub struct ScanTask {
    source: Input,
    /// The predicates the scanner does not fuse. The rows it kept are the lent batch's
    /// selection until the next batch ([`lent_selection`]).
    filter: Option<TaskFilter>,
    /// The predicates of columns the scan computes, which it computes first for the rows
    /// `filter` keeps: the rows it kept are the lent batch's selection, as `filter`'s are.
    late: Option<TaskFilter>,
    output: Output,
    phase: Phase,
    timings: Timings,
    residual_rows: u64,
    /// Room for a lent batch's column views, built in it for each batch the scan lends and
    /// each forwarding write: allocated once, the floor counting it ([`views_bytes`]).
    views: Vec<WcolColumn<'static>>,
    /// The program's computed columns besides its row ids, which the source fills: boxed, so
    /// a scan that computes none holds one pointer.
    computing: Option<Box<Computing>>,
}

/// The planned column a bound on the output's first key filters in the scanner: a top-k's
/// first sort key, or the first key part of the one combine that wants only its smallest
/// groups.
fn bounded_column(program: &ScanProgram, planned: &[u32]) -> Option<u32> {
    let catalog = &program.catalog;
    match &program.output {
        ScanOutput::Rows(rows) => bound_column(rows, catalog, planned),
        ScanOutput::Combine(combines) => match combines.as_slice() {
            [one] if one.smallest.is_some() => {
                (one.group_by.first()).and_then(|&key| bound_slot(key, catalog, planned))
            }
            _ => None,
        },
    }
}

/// The columns `program` computes besides its row ids, if any.
fn open_computing(
    program: &ScanProgram,
    late: &[Predicate],
) -> Result<Option<Box<Computing>>, ScanTaskError> {
    let after = computed_after_filter(program);
    if after.is_empty() {
        return Ok(None);
    }
    let (columns, row_id) = (program.source.input.columns(), program.row_id());
    let read = |id: u32| columns.contains(&id) || row_id == Some(id);
    let limits = computed_limits(program);
    let computing = Computing::staged(&after, &[late], &program.catalog, read, limits)
        .map_err(ScanTaskError::open)?;
    Ok(Some(Box::new(computing)))
}

/// What `program`'s scanner does of its filter, the predicates it fuses and the rows it reads (a
/// read-back's, or all but the deleted), and the predicates left for the task's own filters.
fn split(program: &ScanProgram) -> Result<(Fusion, Vec<Predicate>), ScanTaskError> {
    let input = &program.source.input;
    let groups = input.row_groups();
    let deletes = groups.iter().any(|group| !group.deleted.is_empty());
    if program.filter.is_empty() && !deletes {
        return Ok((Fusion::default(), Vec::new()));
    }
    let split = split_fusion(program, &input.scanned_columns(), program.row_id())
        .map_err(ScanTaskError::open)?;
    let rows = match split.row_ids {
        Some(_) if deletes => {
            return Err(ScanTaskError::open("a read-back's rows are live ones"));
        }
        Some(ids) => Listed::Only(rows_named(ids, groups)),
        None if deletes => Listed::AllBut(groups.iter().map(|g| g.deleted.clone()).collect()),
        None => Listed::All,
    };
    let fused = Fusion {
        rows,
        ..split.fused
    };
    Ok((fused, split.remaining))
}

/// The filter of `predicates`, none for none of them.
fn residual_filter(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
    batch_rows: usize,
) -> Result<Option<TaskFilter>, ScanTaskError> {
    if predicates.is_empty() {
        return Ok(None);
    }
    let filter = BatchFilter::from_predicates(predicates, catalog, batch_rows)
        .map_err(ScanTaskError::open)?;
    // A predicate no kernel runs is refused, as the planner refuses it.
    let filter = filter.ok_or_else(|| {
        ScanTaskError::open(WcolError::new(
            ErrorClass::Refused,
            "the remaining filter is not supported by the batch kernel",
        ))
    })?;
    Ok(Some(TaskFilter::new(filter, batch_rows)))
}

/// Where the task is: the source sends batches until it has no more or the output is full, then
/// the output ends, then its last bytes go, and it has finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Scanning,
    Scanned,
    Ended,
    Finished,
}

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ScanTask>();
};

impl ScanTask {
    /// Open `program`, its output ports' slots `slot_bytes` each: its frames are at most a
    /// slot.
    pub fn open(program: &ScanProgram, slot_bytes: usize) -> Result<Self, ScanTaskError> {
        let (fused, remaining) = split(program)?;
        let source = Input::open(program, program.output.dictionaries(), fused)
            .map_err(ScanTaskError::open)?;
        Self::over(source, program, remaining, slot_bytes)
    }

    /// [`Self::open`] of a program that reads `table`, a table in memory.
    #[cfg(feature = "native")]
    pub fn open_held(
        program: &ScanProgram,
        slot_bytes: usize,
        table: std::sync::Arc<dyn HeldTable>,
    ) -> Result<Self, ScanTaskError> {
        // A table in memory has no scanner: every predicate is left.
        let (_, remaining) = split(program)?;
        let source = Input::held(program, table).map_err(ScanTaskError::open)?;
        Self::over(source, program, remaining, slot_bytes)
    }

    /// The task over `source`, `remaining` of `program`'s predicates its own to run.
    fn over(
        source: Input,
        program: &ScanProgram,
        remaining: Vec<Predicate>,
        slot_bytes: usize,
    ) -> Result<Self, ScanTaskError> {
        let catalog = &program.catalog;
        let batch_rows = program.batch_rows as usize;
        let planned = &program.source.input.scanned_columns();
        let output = Output::open(
            &program.output,
            catalog,
            Sizes {
                slot_bytes,
                batch_rows,
                string_bytes: program.source.input.budgets().string_bytes,
            },
            bounded_column(program, planned),
        )
        .map_err(ScanTaskError::output)?;
        let predicates = early_and_late(program, remaining);
        let computing = open_computing(program, &predicates[1])?;
        let [filter, late] =
            predicates.map(|predicates| residual_filter(&predicates, catalog, batch_rows));
        let (filter, late) = (filter?, late?);
        Ok(Self {
            source,
            filter,
            late,
            output,
            phase: Phase::Scanning,
            timings: Timings::default(),
            residual_rows: 0,
            views: Vec::new(),
            computing,
        })
    }

    /// Make at most one scanner step, or move the output on. Output waiting for a port goes
    /// before the next batch, so at most one batch's frames are held; a combine whose flush
    /// cut a batch short takes the rest of it before the next.
    pub fn step(&mut self) -> Result<Action, ScanTaskError> {
        if let Some(port) = self.output.pending_port() {
            return Ok(Action::Write { port });
        }
        match self.phase {
            Phase::Ended | Phase::Finished => {
                self.phase = Phase::Finished;
                Ok(Action::Finished)
            }
            // Its reads in flight are for rows nobody wants: the host drops what lands late.
            Phase::Scanning if self.output.full() => {
                self.phase = Phase::Scanned;
                Ok(Action::Progress)
            }
            Phase::Scanned => {
                self.output.end().map_err(ScanTaskError::scan)?;
                self.phase = Phase::Ended;
                Ok(Action::Progress)
            }
            Phase::Scanning => {
                let Self {
                    source,
                    filter,
                    late,
                    output,
                    phase,
                    timings,
                    residual_rows,
                    views: room,
                    computing,
                } = self;
                let mut views = emptied_views(mem::take(room));
                let action = 'scan: {
                    if source.growth().is_some() {
                        break 'scan Ok(Action::Grow);
                    }
                    if output.growing().is_some() {
                        break 'scan Ok(Action::Grow);
                    }
                    // A rows output stopped for room, or a combine cut short: computations
                    // before its active one have already consumed the batch.
                    if output.holding() {
                        let (batch, fused) = source
                            .lent(&mut views)
                            .map_err(ScanTaskError::scan)?
                            .ok_or(ScanTaskError::scan("a held batch is no longer lent"))?;
                        let selected = lent_selection([&*filter, &*late], fused);
                        with_computed_again(&batch, computing, |batch| {
                            output.resume(batch, selected)
                        })
                        .map_err(ScanTaskError::scan)?;
                        break 'scan Ok(Action::Progress);
                    }
                    let started = tick();
                    let next = source.next(&mut views).map_err(ScanTaskError::scan)?;
                    timings.source += since(started);
                    match next {
                        Next::Read {
                            ticket,
                            source,
                            offset,
                            length,
                        } => Ok(Action::Read {
                            ticket,
                            source,
                            offset,
                            length,
                        }),
                        Next::Rows(batch, fused) => {
                            if filter.is_some() {
                                *residual_rows += batch.row_count as u64;
                            }
                            let filters = [filter.as_mut(), late.as_mut()];
                            take(&batch, fused, filters, computing, timings, output)?;
                            Ok(Action::Progress)
                        }
                        Next::Stepped => Ok(Action::Progress),
                        Next::Grow => Ok(Action::Grow),
                        // A read completes whatever the scan's consumers do, and its rows join
                        // the frames left open.
                        Next::Reading => Ok(Action::Wait),
                        Next::Claiming => {
                            // Rows that joined a frame left open are not held back while the
                            // scan waits for work.
                            output.close();
                            match output.pending_port() {
                                Some(_) => Ok(Action::Progress),
                                None => Ok(Action::Wait),
                            }
                        }
                        Next::Done => {
                            *phase = Phase::Scanned;
                            Ok(Action::Progress)
                        }
                    }
                };
                *room = emptied_views(views);
                let action = action?;
                // Once the batch is no longer lent: the scanner applies it to the next row
                // group it begins.
                if let Some(bound) = output.bound() {
                    source.bound(bound);
                }
                Ok(action)
            }
        }
    }

    /// Whether its last bytes have gone ([`Action::Finished`]).
    pub(crate) fn finished(&self) -> bool {
        matches!(self.phase, Phase::Finished)
    }

    /// The growth the task waits on its host for ([`crate::transport::spill`]): room
    /// for a page or a dictionary past the scanner's, for the rows its top-k keeps, or for a
    /// batch's text. Until it is answered the task does nothing.
    pub fn growth(&self) -> Option<GrowPlan> {
        self.source.growth().or_else(|| self.output.growing())
    }

    /// The host granted the growth the task asked for, or refused it, which fails the task.
    pub fn grown(&mut self, grant: Grant) -> Result<(), ScanTaskError> {
        if self.source.growth().is_some() {
            return self.source.grown(grant).map_err(ScanTaskError::scan);
        }
        self.output.grown(grant).map_err(ScanTaskError::scan)
    }

    /// The host's answer to claim `ticket`: a unit's id, or `NO_UNIT`, in 4 bytes.
    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), ScanTaskError> {
        self.source
            .answer_claim(ticket, bytes)
            .map_err(ScanTaskError::scan)
    }

    /// Where the host writes read `ticket`'s next bytes on the task's own thread: the rest of
    /// the read's buffer. [`Self::read_landed`] says how many it wrote.
    pub fn read_room(&mut self, ticket: u32) -> Result<&mut [u8], ScanTaskError> {
        self.source.room(ticket).map_err(ScanTaskError::scan)
    }

    /// The host wrote the next `len` of `ticket`'s bytes at the start of [`Self::read_room`].
    pub fn read_landed(&mut self, ticket: u32, len: usize) -> Result<(), ScanTaskError> {
        self.source.landed(ticket, len).map_err(ScanTaskError::scan)
    }

    /// Lend read `ticket`'s buffer, for the host to read the whole read into its start.
    pub fn lend_read(&mut self, ticket: u32) -> Result<Box<[u8]>, ScanTaskError> {
        self.source.lend(ticket).map_err(ScanTaskError::scan)
    }

    /// The host read `len` of `ticket`'s bytes into the buffer [`Self::lend_read`] lent.
    pub fn give_back_read(
        &mut self,
        ticket: u32,
        buf: Box<[u8]>,
        len: usize,
    ) -> Result<(), ScanTaskError> {
        self.source
            .give_back(ticket, buf, len)
            .map_err(ScanTaskError::scan)
    }

    /// Write what waits for `port` into `out`: rows as much as fits, the rest waiting; a
    /// combine's frame whole, or nothing when `out` might not hold it; or forwarded rows into
    /// the frame open in `out`, which must be the slot the port was lent last.
    pub fn write(&mut self, port: u32, out: &mut [u8]) -> Result<Written, ScanTaskError> {
        let started = tick();
        // Forwarded rows are read where they lie: the batch is still lent, with the columns
        // computed for it, which an aggregate may read.
        let output = &mut self.output;
        let mut views = emptied_views(mem::take(&mut self.views));
        let batch = match output.needs_rows(port) {
            true => (self.source.lent(&mut views))
                .map_err(ScanTaskError::scan)?
                .map(|(batch, _)| batch),
            false => None,
        };
        let written = match batch {
            Some(batch) => with_computed_again(&batch, &mut self.computing, |batch| {
                output.write(port, out, Some(batch))
            }),
            None => output.write(port, out, None),
        };
        self.views = emptied_views(views);
        self.timings.write += since(started);
        written.map_err(ScanTaskError::scan)
    }

    /// Encoding-level kernel coverage, including residual batch-filter rows.
    pub fn counters(&self) -> wcol_parquet::Counters {
        let mut counters = self.source.counters();
        counters.residual_rows += self.residual_rows;
        counters
    }

    /// What the scan reserved, by part, and the most of the dictionary copy it has held: the
    /// scanner's parts' peaks are its [`Self::counters`].
    pub fn memory(&self) -> super::ScanMemory {
        self.source.memory()
    }

    /// Combiner traffic: empty when the scan sends rows rather than frames.
    pub fn combine_stats(&self) -> wcol_aggregate::CombineStats {
        self.output.combine_stats()
    }

    /// The scan's keying: empty when the scan sends rows rather than frames.
    pub fn keying_stats(&self) -> combine::KeyingStats {
        self.output.keying_stats()
    }

    /// Where the task's time has gone so far: natively, 0 in Wasm.
    pub fn timings(&self) -> Timings {
        let ns = self.source.source_ns();
        match self.output.combine_timings() {
            None => {
                let mut t = self.timings;
                t.decompress = ns.decompress;
                t.decode = ns.decode;
                t
            }
            Some(mut t) => {
                t.source = self.timings.source;
                t.decompress = ns.decompress;
                t.decode = ns.decode;
                t.filter = self.timings.filter;
                t.write = self.timings.write;
                t
            }
        }
    }

    /// The output ports the task writes: one, one per range, or one per partition; none for
    /// a resident k-means.
    pub fn ports(&self) -> u32 {
        self.output.ports()
    }
}

#[cfg(feature = "kmeans")]
impl ScanTask {
    /// The k-means its rows load into (`RowSend::Resident`), which the host drives by
    /// command once the scan has finished.
    pub fn resident(&self) -> Option<&crate::tasks::iterative::ResidentExec> {
        self.output.resident()
    }

    pub fn resident_mut(&mut self) -> Option<&mut crate::tasks::iterative::ResidentExec> {
        self.output.resident_mut()
    }
}

/// Whether the task can run `program` on the slots a host gives its ports
/// ([`OUTPUT_SLOTS`]). The planner asks before it encodes a program, so a job the task
/// cannot run fails planning.
pub fn check(program: &ScanProgram) -> Result<(), ScanTaskError> {
    match &program.output {
        ScanOutput::Rows(_) => Ok(()),
        ScanOutput::Combine(combines) => {
            let ports: usize = combines.iter().map(|c| c.partitions as usize).sum();
            let slot_bytes = port_bytes(OUTPUT_SLOTS, ports.max(1));
            for combine in combines {
                combine::config(combine, &program.catalog, slot_bytes)
                    .map(drop)
                    .map_err(ScanTaskError::Combine)?;
            }
            Ok(())
        }
    }
}

/// What a scan's source gives its computed columns.
fn computed_limits(program: &ScanProgram) -> Limits {
    let budgets = program.source.input.budgets();
    Limits {
        batch_rows: program.batch_rows as usize,
        dictionary_bytes: budgets.dictionary_bytes,
        // A batch's values of a text column are lent from one page, or packed in its strings.
        text_bytes: budgets.page_bytes.max(budgets.string_bytes),
    }
}

/// A scan's residual predicates as its two filters run them: those that test no column it
/// computes, before it computes them, and the rest after.
fn early_and_late(program: &ScanProgram, remaining: Vec<Predicate>) -> [Vec<Predicate>; 2] {
    let computed = |column: u32| {
        (program.computed.iter()).any(|c| c.id == column && c.expr != ColumnExpr::RowId)
    };
    let (late, early) = (remaining.into_iter()).partition(|p| p.columns().any(computed));
    [early, late]
}

/// `batch`'s rows that the filters keep, to `output`: the residual filter's, then the late
/// one's of the columns it tests, computed for them, with the other columns computed for its. A
/// row output's time counts as build; a combine counts its own. Fused bits are borrowed from the
/// scanner; a filter marks the AND of the rows before it and its predicates in its own mask.
fn take(
    batch: &WcolBatch<'_>,
    fused_words: Option<&[u32]>,
    [filter, late]: [Option<&mut TaskFilter>; 2],
    computing: &mut Option<Box<Computing>>,
    timings: &mut Timings,
    output: &mut Output,
) -> Result<(), ScanTaskError> {
    let started = tick();
    let selected = match filter {
        None => fused_words,
        Some(filter) => Some(
            filter
                .select(batch, fused_words)
                .map_err(ScanTaskError::scan)?,
        ),
    };
    timings.filter += since(started);
    let started = tick();
    let taken = compute_and_filter(batch, computing, 0, late, selected).and_then(|selected| {
        with_computed(batch, computing, selected, |batch| {
            output.take(batch, selected)
        })
    });
    timings.build += since(started);
    taken.map_err(ScanTaskError::scan)
}

/// The rows of the lent batch its outputs take: those the last of its `filters` marked in it,
/// which its mask holds until the next batch, or else the scanner's fused bits, or all of them.
fn lent_selection<'a>(
    filters: [&'a Option<TaskFilter>; 2],
    fused: Option<&'a [u32]>,
) -> Option<&'a [u32]> {
    let last = filters.into_iter().rev().flatten().next();
    last.map(TaskFilter::kept).or(fused)
}

/// The columns a scan computes after its filter: all but its row ids, which its source
/// fills. A dictionary one derives is shared, so rows a rows output copies keep it as they
/// keep the scanner's.
fn computed_after_filter(program: &ScanProgram) -> Vec<Computed> {
    (program.computed.iter())
        .filter(|column| column.expr != ColumnExpr::RowId)
        .cloned()
        .collect()
}

mod fusion;
mod memory;
#[cfg(test)]
mod tests;
