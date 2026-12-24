//! The scan task (`docs/scan-task.md`): the scanner's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;
use std::mem;

use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::kernels::topk::TopKOp;
use crate::program::compute::{ColumnExpr, Computed};
use crate::program::types::{ClaimUnit, SortTarget};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{emptied_views, WcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

use super::combine::{self, ROW_HASH_BYTES};
#[cfg(feature = "csv")]
use super::csv::CsvScan;
use super::input::Input;
use super::program::ingest::{IngestGroup, IngestGroupChunk};
use super::program::scanner::RowGroupAt;
use super::program::{
    predicates_bytes, RowGroups, RowSend, Rows, ScanInput, ScanOutput, ScanProgram,
};
use super::source::{skipping_bytes, Next};
use super::timings::{since, tick, Timings};
use crate::tasks::output::{top_k_room, with_computed, OpenError, Output};
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::{parquet_sink_bytes, SINK_BYTES};
use crate::tasks::scan::program::scanner::{scan_bytes, Unscannable};
use crate::transport::port_budget::{port_bytes, Slots, OUTPUT_SLOTS};
use wcol_aggregate::combine::Combiner;
use wcol_parquet::footer::Chunk;
use wcol_parquet::Listed;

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

/// What [`ScanTask::write`] put in a port's slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// Bytes that go with the slot: none when what waits for the port might not fit what is
    /// left of it, which then goes as it is.
    Bytes(usize),
    /// Rows joined a frame left open in the slot: the slot goes nowhere, and is lent to the
    /// port again, until the frame closes ([`wcol_aggregate::combine::Wrote::Held`]).
    Held,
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

    fn scan(error: impl Into<WcolError>) -> Self {
        Self::Scan(error.into())
    }
}

/// A combine the planner let through is its bug, unless the allocator refused the combiner.
impl From<ScanTaskError> for WcolError {
    fn from(error: ScanTaskError) -> Self {
        let class = match &error {
            ScanTaskError::Combine(why) => why.class(),
            ScanTaskError::Open(why) | ScanTaskError::Scan(why) => why.class(),
        };
        WcolError::new(class, error.to_string())
    }
}

impl fmt::Display for ScanTaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Combine(why) => write!(f, "the scan task cannot combine: {why:?}"),
            Self::Open(why) => write!(f, "the scan task cannot open: {why}"),
            Self::Scan(why) => write!(f, "the scan task failed: {why}"),
        }
    }
}

impl std::error::Error for ScanTaskError {}

pub struct ScanTask {
    source: Input,
    /// The predicates the scanner does not fuse. Its mask is the lent batch's selection until
    /// the next batch: an output that stopped in the batch goes on in it by that mask, and the
    /// filter does not run again ([`lent_selection`]).
    filter: Option<BatchFilter>,
    /// The predicates of columns the scan computes, which it computes first for the rows
    /// `filter` keeps: its mask is the lent batch's selection, as `filter`'s is.
    late: Option<BatchFilter>,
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

/// Where the task is: the source sends batches until it has no more or the output is full, then
/// the output ends, then its last bytes go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Scanning,
    Scanned,
    Ended,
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
        let catalog = &program.catalog;
        let batch_rows = program.batch_rows as usize;
        let dictionaries = program.output.dictionaries();
        let mut source = Input::open(program, dictionaries).map_err(ScanTaskError::open)?;
        let planned = &program.source.input.scanned_columns();
        let bounded = match &program.output {
            ScanOutput::Rows(rows) => bound_column(rows, catalog, planned),
            ScanOutput::Combine(combines) => match combines.as_slice() {
                [one] if one.smallest.is_some() => {
                    (one.group_by.first()).and_then(|&key| bound_slot(key, catalog, planned))
                }
                _ => None,
            },
        };
        let output = Output::open(
            &program.output,
            catalog,
            slot_bytes,
            batch_rows,
            program.source.input.budgets().string_bytes,
            bounded,
        )
        .map_err(|why| match why {
            OpenError::Combine(why) => ScanTaskError::Combine(why),
            OpenError::Rows(why) => ScanTaskError::Open(why),
        })?;
        let after = computed_after_filter(program);
        let computing = if after.is_empty() {
            None
        } else {
            let (columns, row_id) = (program.source.input.columns(), program.row_id());
            let read = |id: u32| columns.contains(&id) || row_id == Some(id);
            let limits = computed_limits(program);
            let computing =
                Computing::open(&after, catalog, read, limits).map_err(ScanTaskError::open)?;
            Some(Box::new(computing))
        };
        let groups = program.source.input.row_groups();
        let deletes = groups.iter().any(|group| !group.deleted.is_empty());
        let filter = if program.filter.is_empty() && !deletes {
            Vec::new()
        } else {
            let split =
                split_fusion(program, planned, program.row_id()).map_err(ScanTaskError::open)?;
            if let Some(scanner) = source.parquet_mut() {
                let rows = match split.row_ids {
                    Some(_) if deletes => {
                        return Err(ScanTaskError::open("a read-back's rows are live ones"));
                    }
                    Some(ids) => Listed::Only(scanner.rows_named(ids)),
                    None if deletes => {
                        Listed::AllBut(groups.iter().map(|g| g.deleted.clone()).collect())
                    }
                    None => Listed::All,
                };
                let selects = rows != Listed::All;
                let fused = wcol_parquet::Fusion {
                    rows,
                    ..split.fused
                };
                if !fused.specs.is_empty() || selects {
                    scanner.set_fusion(fused).map_err(ScanTaskError::open)?;
                }
            }
            split.remaining
        };
        let [filter, late] = early_and_late(program, filter).map(|predicates| {
            if predicates.is_empty() {
                return Ok(None);
            }
            let filter = BatchFilter::from_predicates(&predicates, catalog, batch_rows)
                .map_err(ScanTaskError::open)?;
            // A predicate no kernel runs is refused, as the planner refuses it.
            filter.map(Some).ok_or_else(|| {
                ScanTaskError::open(WcolError::new(
                    ErrorClass::Refused,
                    "the remaining filter is not supported by the batch kernel",
                ))
            })
        });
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
            Phase::Ended => Ok(Action::Finished),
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
                        with_computed(&batch, computing, |batch| output.resume(batch, selected))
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

    /// The growth the task waits on its host for, encoded ([`crate::transport::spill`]): room
    /// for a page or a dictionary past the scanner's, for the rows its top-k keeps, or for a
    /// batch's text. Until it is answered the task does nothing.
    pub fn growth(&self) -> Option<&[u8]> {
        self.source.growth().or_else(|| self.output.growing())
    }

    /// The host granted the growth the task asked for, or refused it, which fails the task.
    pub fn grown(&mut self, ok: bool) -> Result<(), ScanTaskError> {
        if self.source.growth().is_some() {
            return self.source.grown(ok).map_err(ScanTaskError::scan);
        }
        self.output.grown(ok).map_err(ScanTaskError::scan)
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

    /// The host gave up on `ticket`: a claim is asked again, and a read fails the scan.
    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), ScanTaskError> {
        self.source.cancel_read(ticket).map_err(ScanTaskError::scan)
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
            Some(batch) => with_computed(&batch, &mut self.computing, |batch| {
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
    pub fn keying_stats(&self) -> super::KeyingStats {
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

/// Everything a scan of `program` holds, the floor a host reserves, with its pool's `outputs`
/// slots: its source ([`source_bytes`]) and its room for a batch's column views
/// ([`views_bytes`]); its predicates', fused and residual
/// ([`filters_bytes`]); each combine's table ([`Combiner::bytes_for`]), keying
/// ([`combine::keying_bytes`]) and least first key parts ([`combine::least_bytes`]); or a rows
/// output's rows ([`row_output_bytes`]); and the decoded program itself, held while the task
/// opens ([`ScanProgram::heap_bytes`]).
pub fn task_bytes(
    program: &ScanProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the scan's floor is larger than memory");
    let batch_rows = program.batch_rows as usize;
    // A batch lends each column the scan reads, and its row ids if it has them; one that
    // computes columns lends it again with them.
    let lent = program.source.input.columns().len() + usize::from(program.row_id().is_some());
    let computed = computed_bytes(program, lent);
    let filters = filters_bytes(program)?;
    let scanner = source_bytes(program)?
        .checked_add(program.heap_bytes())
        .and_then(|bytes| bytes.checked_add(views_bytes(lent)))
        .and_then(|bytes| bytes.checked_add(computed))
        .and_then(|bytes| bytes.checked_add(filters))
        .ok_or_else(too_large)?;
    let output = output_bytes(
        &program.output,
        &program.catalog,
        batch_rows,
        program.source.input.budgets().string_bytes,
        slots,
    )?;
    slots
        .output
        .checked_mul(outputs)
        .and_then(|slots| slots.checked_add(scanner)?.checked_add(output))
        .ok_or_else(too_large)
}

/// What a scan's or a join's output stage holds, `string_bytes` of room for a rows output's
/// text: each combine's table ([`Combiner::bytes_for`]), keying ([`combine::keying_bytes`])
/// and least first key parts ([`combine::least_bytes`]); or a rows output's rows
/// ([`row_output_bytes`]).
pub(crate) fn output_bytes(
    output: &ScanOutput,
    catalog: &[CatalogColumn],
    batch_rows: usize,
    string_bytes: usize,
    slots: Slots,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the output's floor is larger than memory");
    let rows = match output {
        ScanOutput::Rows(rows) => {
            row_output_bytes(rows, batch_rows, string_bytes).ok_or_else(too_large)?
        }
        ScanOutput::Combine(_) => 0,
    };
    output.combines().iter().try_fold(rows, |sum, combine| {
        let config =
            combine::config(combine, catalog, slots.output).map_err(ScanTaskError::Combine)?;
        let table = Combiner::bytes_for(&config)
            .map_err(|err| ScanTaskError::Combine(Unsupported::Config(err)))?;
        let keying = combine::keying_bytes(&config, batch_rows);
        let least = combine.smallest.map_or(0, combine::least_bytes);
        sum.checked_add(table)
            .and_then(|sum| sum.checked_add(keying))
            .and_then(|sum| sum.checked_add(least))
            .ok_or_else(too_large)
    })
}

/// Bytes a copied row takes in each column at most, besides its strings: its value or
/// dictionary id, its null byte and its string offset, eight bytes each.
const ROW_VALUE_BYTES: usize = 24;
/// Bytes a batch of copied rows takes in each column besides its values: the column, its
/// vectors and its dictionary handle.
const BATCH_COLUMN_BYTES: usize = 128;

/// The most `batches` batches holding `rows` copied rows in all take, `columns` columns each,
/// besides their strings (`OwnedWcolBatch`): what a floor counts for rows a task holds.
pub(crate) fn rows_bytes(batches: usize, rows: usize, columns: usize) -> Option<usize> {
    let values = rows.checked_mul(ROW_VALUE_BYTES)?;
    let headers = batches.checked_mul(BATCH_COLUMN_BYTES)?;
    values.checked_add(headers)?.checked_mul(columns)
}

/// What a scan's computed columns besides its row ids hold ([`Computing::bytes_for`]), and
/// its room for a batch's views with them, besides the `lent` it reads.
fn computed_bytes(program: &ScanProgram, lent: usize) -> usize {
    let after = computed_after_filter(program);
    if after.is_empty() {
        return 0;
    }
    let held = Computing::bytes_for(&after, computed_limits(program));
    held.saturating_add(views_bytes(lent + after.len()))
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

/// What a scan's predicates hold ([`split_fusion`]): those its scanner fuses
/// ([`fused_bytes`]), and those it does not on its residual filters, each as a `CASE`'s does
/// ([`BatchFilter::bytes_for`]): its mask, a byte for each entry of the dictionary each
/// predicate last tested, and each IN's compiled list; and the predicates themselves, copied
/// from the program, while they compile. The scanner charges a dictionary of `n` entries at
/// least `4n` bytes of its room.
fn filters_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    let fusible = program.source.input.scanned_columns();
    let split = split_fusion(program, &fusible, program.row_id()).map_err(ScanTaskError::open)?;
    let fused = fused_bytes(&split.fused.specs);
    if split.remaining.is_empty() {
        return Ok(fused);
    }
    let batch_rows = program.batch_rows as usize;
    let entries = program.source.input.budgets().dictionary_bytes / 4;
    let copied = predicates_bytes(&split.remaining).saturating_add(fused);
    Ok(early_and_late(program, split.remaining)
        .iter()
        .filter(|predicates| !predicates.is_empty())
        .map(|predicates| BatchFilter::bytes_for(predicates, batch_rows, entries))
        .fold(copied, usize::saturating_add))
}

/// What the scanner holds of the predicates it fuses: its copy of them, and each IN's compiled
/// list ([`wcol_predicate::in_bytes`]), as long as an IN (subquery)'s set may be. Twice: a
/// bound recompiles them as a row group begins ([`wcol_parquet::Scanner::bound`]), while the
/// scanner still holds the last compile and copies its predicates to add the bound.
fn fused_bytes(fused: &[Predicate]) -> usize {
    let lists = fused.iter().map(|predicate| match predicate {
        Predicate::In { values, .. } => wcol_predicate::in_bytes(values),
        _ => 0,
    });
    lists
        .fold(predicates_bytes(fused), usize::saturating_add)
        .saturating_mul(2)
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

/// What a room for column views holds once it has held `columns` views ([`ScanTask`]'s
/// and [`RowOutput`]'s): kept across batches, so counted in the floor.
fn views_bytes(columns: usize) -> usize {
    columns * size_of::<WcolColumn<'static>>()
}

/// What a scan holds of its source as it runs: a unit's groups or splits, by claim unit, and
/// what its reader holds ([`parquet_bytes`], [`CsvScan::bytes_for`]).
fn source_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    let units = &program.source.claim_units;
    let grouped: usize = units.iter().map(|unit| unit.row_groups.len()).sum();
    let claims = units.len() * size_of::<ClaimUnit>() + grouped * size_of::<u32>();
    let read = match &program.source.input {
        ScanInput::Parquet(parquet) => parquet_bytes(program, parquet)?,
        #[cfg(feature = "csv")]
        ScanInput::Csv(csv) => CsvScan::bytes_for(csv, program.batch_rows as usize),
    };
    Ok(claims.saturating_add(read))
}

/// What a scan of Parquet holds: the scanner's ([`scan_bytes`]: its reads, pages, dictionaries
/// and strings, and a rows output's dictionary copy and row ids); its row groups' chunks as its
/// program has them, and the footer it reads them by (`groups_footer`), each row group's chunk
/// of each of its columns: 48 KiB for a scan of one column of full hits' 226 row groups, 76 KiB
/// for two; and their footer bounds, if a bound may skip row groups by them
/// ([`skipping_bytes`]).
fn parquet_bytes(program: &ScanProgram, parquet: &RowGroups) -> Result<usize, ScanTaskError> {
    let unscannable = |err: Unscannable| ScanTaskError::open(err.to_string());
    let footer = program.footer().map_err(unscannable)?;
    let RowGroups { groups, scan } = parquet;
    let (batch_rows, dictionaries) = (program.batch_rows as usize, program.output.dictionaries());
    let scanner = scan_bytes(&footer, scan, batch_rows, dictionaries).map_err(unscannable)?;
    let chunks: usize = groups.iter().map(|group| group.chunks.len()).sum();
    let planned = groups.len() * size_of::<IngestGroup>() + chunks * size_of::<IngestGroupChunk>();
    // A footer row group's rows and where it is, and its chunks.
    let read = groups.len() * (size_of::<u64>() + size_of::<RowGroupAt>())
        + groups.len() * footer.columns.len() * size_of::<Chunk>();
    Ok(scanner + planned + read + skipping_bytes(groups, footer.columns.len()))
}

/// What a rows output holds besides the scanner's, its sink's ([`SINK_BYTES`], and
/// [`parquet_sink_bytes`] of a batch for Parquet) and its room for its columns' views included.
/// Without a top-k: a batch of selected rows, copied and staged until its frames are written,
/// and the room its text starts with, `string_bytes`. The text a batch lends is the footer's
/// to bound only by its pages, many times a batch's, so a batch whose text needs more grows
/// that room by grants before it is copied ([`RowOutput::take`]). With a top-k of `n`: its own
/// structures ([`TopKOp::bytes_for`]), the batch it answers with no rows, and the room its rows
/// start with ([`top_k_room`]). Its rows keep no dictionary, so the scanner lends them
/// (`ScanOutput::dictionaries`), and rows longer than its room grow it by grants.
fn row_output_bytes(rows: &Rows, batch_rows: usize, string_bytes: usize) -> Option<usize> {
    let columns = rows.columns.len();
    let batch = rows_bytes(1, batch_rows, columns)?.checked_add(string_bytes)?;
    let held = match rows.top_k() {
        None => batch,
        Some(top) => {
            let n = usize::try_from(top.n).ok()?;
            TopKOp::bytes_for(n, top.keys.len())?
                .checked_add(rows_bytes(1, 0, columns)?)?
                .checked_add(top_k_room(n, columns)?)?
        }
    };
    let send = match &rows.send {
        RowSend::Parquet { format, .. } => parquet_sink_bytes(*format, batch)?,
        RowSend::Hash { keys, .. } => hash_split_bytes(batch_rows, columns, keys.len())?,
        RowSend::Coordinator | RowSend::Ranges { .. } => 0,
        #[cfg(feature = "kmeans")]
        RowSend::Resident(_) => 0,
    };
    held.checked_add(SINK_BYTES)?
        .checked_add(send)?
        .checked_add(views_bytes(columns))
}

/// What splitting a batch of `batch_rows` rows of `columns` columns by the hash of `keys` of
/// them holds besides the batch ([`RowSink::push`]): its parts, each row's key and hash, the
/// key's numeric parts written (`ROW_HASH_BYTES`). A text key's bytes are its column's, counted
/// in the text copies.
fn hash_split_bytes(batch_rows: usize, columns: usize, keys: usize) -> Option<usize> {
    let key = keys
        .checked_mul(size_of::<u64>())?
        .checked_add(ROW_HASH_BYTES)?;
    rows_bytes(1, batch_rows, columns)?.checked_add(batch_rows.checked_mul(key)?)
}

/// `batch`'s rows that the filters keep, to `output`: the residual filter's, then the late
/// one's of the columns computed for them. A row output's time counts as build; a combine
/// counts its own. Fused bits are borrowed from the scanner; a filter marks the AND of the
/// rows before it and its predicates in its own mask.
fn take(
    batch: &WcolBatch<'_>,
    fused_words: Option<&[u32]>,
    [filter, late]: [Option<&mut BatchFilter>; 2],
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
    if let Some(computing) = computing.as_mut() {
        computing
            .fill(batch, selected)
            .map_err(ScanTaskError::scan)?;
    }
    let taken = with_computed(batch, computing, |batch| {
        let selected = match late {
            None => selected,
            Some(late) => Some(late.select(batch, selected)?),
        };
        output.take(batch, selected)
    });
    timings.build += since(started);
    taken.map_err(ScanTaskError::scan)
}

/// The rows of the lent batch its outputs take: those the last of its `filters` marked in it,
/// which its mask holds until the next batch, or else the scanner's fused bits, or all of them.
fn lent_selection<'a>(
    filters: [&'a Option<BatchFilter>; 2],
    fused: Option<&'a [u32]>,
) -> Option<&'a [u32]> {
    let last = filters.into_iter().rev().flatten().next();
    last.map(BatchFilter::mask).or(fused)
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

struct FusionSplit {
    fused: wcol_parquet::Fusion,
    /// The row ids a filter on the row-id column lists, for the scanner to keep
    /// ([`ParquetScan::rows_named`]).
    row_ids: Option<Vec<i64>>,
    remaining: Vec<Predicate>,
}

/// The scanner accepts the predicates it can evaluate; the rest stay on [`BatchFilter`].
/// Output requirements decide materialize; accepted predicates decide filter.
///
/// A predicate whose column is not among `planned` is not a missing scan: row ids are filled
/// after decode and never appear in the Parquet footer. A list of ids on `row_id`, the row-id
/// column, is the rows the scanner keeps, so that no column reads the others (a late read's
/// read-back); any other predicate on them stays on [`BatchFilter`], which runs once the lent
/// batch includes them.
fn split_fusion(
    program: &ScanProgram,
    planned: &[u32],
    row_id: Option<u32>,
) -> WcolResult<FusionSplit> {
    let mut needed = needed_catalog_ids(&program.output);
    needed.extend(
        program
            .computed
            .iter()
            .flat_map(|column| column.expr.inputs()),
    );
    let mut specs = Vec::with_capacity(program.filter.len());
    let mut spec_from_filter = Vec::with_capacity(program.filter.len());
    let mut remaining = Vec::new();
    let mut row_ids = None;
    for (i, predicate) in program.filter.iter().enumerate() {
        let mut tested = predicate.columns();
        if let Some(column) = tested.find(|&id| program.catalog.get(id as usize).is_none()) {
            return Err(format!("filter column {column} is not in the catalog").into());
        }
        // No scanner kernel runs an OR: it stays on the batch, over every column it tests.
        if let Predicate::Or(_) = predicate {
            needed.extend(predicate.columns());
            remaining.push(predicate.clone());
            continue;
        }
        let mut spec = predicate.clone();
        let catalog_id = spec.column();
        if row_ids.is_none() && row_id == Some(catalog_id) {
            if let Some(ids) = listed_ids(predicate) {
                row_ids = Some(ids);
                continue;
            }
        }
        let Some(planned_idx) = planned.iter().position(|&id| id == catalog_id) else {
            remaining.push(predicate.clone());
            continue;
        };
        spec.set_column(planned_idx as u32);
        specs.push(spec);
        spec_from_filter.push(i);
    }
    let meta: Vec<wcol_predicate::ColumnMeta> = planned
        .iter()
        .map(|&catalog_id| wcol_predicate::ColumnMeta::of(&program.catalog[catalog_id as usize]))
        .collect();
    let plan = wcol_parquet::plan_fusion(&specs, &meta);
    let mut fused_slots = vec![false; planned.len()];
    let mut residual_slots = vec![false; planned.len()];
    for &i in &plan.residual {
        remaining.push(program.filter[spec_from_filter[i]].clone());
        residual_slots[specs[i].column() as usize] = true;
    }
    for spec in &plan.accepted {
        fused_slots[spec.column() as usize] = true;
    }
    let mut roles = vec![wcol_parquet::ColumnRole::Materialize; planned.len()];
    for (i, &catalog_id) in planned.iter().enumerate() {
        let materialize = needed.contains(&catalog_id) || residual_slots[i];
        roles[i] = wcol_parquet::ColumnRole::from_usage(materialize, fused_slots[i]);
    }
    Ok(FusionSplit {
        fused: wcol_parquet::Fusion {
            roles,
            specs: plan.accepted,
            rows: Listed::All,
        },
        row_ids,
        remaining,
    })
}

/// The ids a predicate keeps if it is a list of them: `IN` of integers, not negated.
fn listed_ids(predicate: &Predicate) -> Option<Vec<i64>> {
    match predicate {
        Predicate::In {
            values,
            negated: false,
            ..
        } => values
            .iter()
            .map(|value| match value {
                Literal::Int(id) => Some(*id),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn needed_catalog_ids(output: &ScanOutput) -> Vec<u32> {
    match output {
        ScanOutput::Rows(rows) => {
            let mut ids = rows.columns.clone();
            if let Some(top) = rows.top_k() {
                for key in &top.keys {
                    if let SortTarget::Column(column) = key.target {
                        ids.push(column);
                    }
                }
            }
            match &rows.send {
                RowSend::Parquet {
                    partition_columns, ..
                } => ids.extend_from_slice(partition_columns),
                RowSend::Ranges { keys, .. } => {
                    for key in keys {
                        if let SortTarget::Column(column) = key.target {
                            ids.push(column);
                        }
                    }
                }
                RowSend::Hash { keys, .. } => ids.extend_from_slice(keys),
                RowSend::Coordinator => {}
                #[cfg(feature = "kmeans")]
                RowSend::Resident(_) => {}
            }
            ids
        }
        ScanOutput::Combine(combines) => {
            let mut ids = Vec::new();
            for combine in combines {
                ids.extend_from_slice(&combine.group_by);
                for agg in &combine.aggregates {
                    if let Some(column) = agg.column {
                        ids.push(column);
                    }
                }
            }
            ids
        }
    }
}

/// The planned column (an index into `planned`) that a top-k's bound ([`TopKOp::bound`])
/// filters in the scanner: its first key's, when the scanner fuses an integer comparison on
/// it. `None` without a top-k, or where the scanner cannot, so that no rows are dropped early.
fn bound_column(rows: &Rows, catalog: &[CatalogColumn], planned: &[u32]) -> Option<u32> {
    let SortTarget::Column(column) = rows.top_k()?.keys.first()?.target else {
        return None;
    };
    bound_slot(column, catalog, planned)
}

/// Column `column`'s planned slot, when the scanner fuses an integer comparison on it, for a
/// bound to drop rows there.
fn bound_slot(column: u32, catalog: &[CatalogColumn], planned: &[u32]) -> Option<u32> {
    let slot = planned.iter().position(|&id| id == column)?;
    let meta = wcol_predicate::ColumnMeta::of(catalog.get(column as usize)?);
    let probe = Predicate::Compare {
        column: 0,
        op: CmpOp::LtEq,
        value: Literal::Int(0),
    };
    let fused = wcol_parquet::plan_fusion(&[probe], &[meta])
        .residual
        .is_empty();
    fused.then_some(slot as u32)
}

#[cfg(test)]
mod tests;
