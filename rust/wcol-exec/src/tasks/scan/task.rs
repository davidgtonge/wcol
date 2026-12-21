//! The scan task (`docs/scan-task.md`): the scanner's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;
use std::mem;

use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::kernels::project::ProjectOp;
use crate::kernels::sort::RowSortKey;
use crate::kernels::topk::{Offered, TopKOp};
use crate::program::compute::{ColumnExpr, Computed};
use crate::program::types::{ClaimUnit, SortTarget};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{emptied_views, OwnedWcolBatch, WcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

use super::combine::{self, CombineOutput, ROW_HASH_BYTES};
use super::program::ingest::{IngestGroup, IngestGroupChunk};
use super::program::{predicates_bytes, RowSend, Rows, ScanOutput, ScanProgram, ScanSource};
use super::source::{skipping_bytes, Next, ParquetScan};
use super::timings::{since, tick, Timings};
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::RowSink;
use crate::tasks::row_sink::{parquet_sink_bytes, SINK_BYTES};
use crate::tasks::scan::program::scanner::{scan_bytes, scan_config, ScanFooter, Unscannable};
use crate::transport::port_budget::{port_bytes, Slots, OUTPUT_SLOTS};
use crate::transport::spill::Room;
use wcol_aggregate::combine::Combiner;
use wcol_parquet::footer::Chunk;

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
    fn open(error: impl Into<WcolError>) -> Self {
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
    source: ParquetScan,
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

/// Each output is boxed: they differ in size by more than clippy's `large_enum_variant` allows,
/// whichever is larger.
enum Output {
    Rows(Box<RowOutput>),
    Combine(Box<Combines>),
}

/// Sequential computations on one lent batch. Decode and filter run once; each computation
/// consumes the same columns and selection. Backpressure keeps the batch and resumes the
/// active computation without repeating work the others have already done.
struct Combines {
    items: Vec<CombineOutput>,
    /// Computation currently consuming the lent batch.
    active: usize,
    /// The planned column the smallest groups' bound filters in the scanner: their first key
    /// part's ([`bound_slot`]), when one computation wants only its smallest groups.
    bounded: Option<u32>,
}

/// Where the task is: the source sends batches, then the output ends, then its last bytes go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Scanning,
    Scanned,
    Ended,
}

/// `Rows`: the program's columns of each batch's selected rows, or the top-k of them, sent
/// where the program says.
struct RowOutput {
    columns: ProjectOp,
    top_k: Option<TopKOp>,
    /// What the rows it holds may take past their floor, which grows as its host grants it: a
    /// top-k's kept rows, or else the text of the batch it copies ([`row_output_bytes`]).
    room: Room,
    /// The row of the lent batch it stopped at for room, which it goes on from there: a top-k
    /// offers it next, and a copy, which takes the batch whole, starts it again.
    stopped: Option<usize>,
    /// The planned column the top-k's bound filters in the scanner ([`bound_column`]).
    bounded: Option<u32>,
    sink: RowSink,
    /// Room for the program's columns of each batch, as [`ScanTask`]'s for the batch's.
    views: Vec<WcolColumn<'static>>,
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
        let mut source = ParquetScan::open(program, dictionaries).map_err(ScanTaskError::open)?;
        let output = match &program.output {
            ScanOutput::Rows(rows) => {
                let bounded = bound_column(rows, catalog, source.planned_columns());
                let strings = usize::try_from(program.source.scan.string_bytes)
                    .map_err(|_| ScanTaskError::open("the string buffer does not fit"))?;
                Output::Rows(Box::new(RowOutput::open(
                    rows, catalog, slot_bytes, strings, bounded,
                )?))
            }
            ScanOutput::Combine(combines) => {
                let mut open = Combines::open(combines, catalog, slot_bytes, batch_rows)
                    .map_err(ScanTaskError::Combine)?;
                open.bounded = match combines.as_slice() {
                    [one] if one.smallest.is_some() => one
                        .group_by
                        .first()
                        .and_then(|&key| bound_slot(key, catalog, source.planned_columns())),
                    _ => None,
                };
                Output::Combine(Box::new(open))
            }
        };
        let after = computed_after_filter(program);
        let computing = if after.is_empty() {
            None
        } else {
            let (planned, row_id) = (source.planned_columns(), program.row_id());
            let read = |id: u32| planned.contains(&id) || row_id == Some(id);
            let limits = computed_limits(program);
            let computing =
                Computing::open(&after, catalog, read, limits).map_err(ScanTaskError::open)?;
            Some(Box::new(computing))
        };
        let filter = if program.filter.is_empty() {
            Vec::new()
        } else {
            let planned = source.planned_columns();
            let split = split_fusion(program, planned, source.row_id_column())
                .map_err(ScanTaskError::open)?;
            let fused = wcol_parquet::Fusion {
                rows: split.row_ids.map(|ids| source.rows_named(ids)),
                ..split.fused
            };
            if !fused.specs.is_empty() || fused.rows.is_some() {
                source.set_fusion(fused).map_err(ScanTaskError::open)?;
            }
            split.remaining
        };
        let [filter, late] = early_and_late(program, filter).map(|predicates| {
            if predicates.is_empty() {
                return Ok(None);
            }
            let filter = BatchFilter::from_predicates(&predicates, catalog, batch_rows)
                .map_err(ScanTaskError::open)?;
            // A predicate no kernel runs, such as a text range: what the filters do not run is
            // refused, as the planner refuses it.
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
                    if let Output::Rows(rows) = output {
                        if rows.growing().is_some() {
                            break 'scan Ok(Action::Grow);
                        }
                        if rows.holding() {
                            let (batch, fused) = source
                                .lent(&mut views)
                                .map_err(ScanTaskError::scan)?
                                .ok_or(ScanTaskError::scan("a held batch is no longer lent"))?;
                            let selected = lent_selection([&*filter, &*late], fused);
                            with_computed(&batch, computing, |batch| rows.offer(batch, selected))
                                .map_err(ScanTaskError::scan)?;
                            break 'scan Ok(Action::Progress);
                        }
                    }
                    if let Output::Combine(combines) = output {
                        if combines.holding() {
                            let (batch, fused) = source
                                .lent(&mut views)
                                .map_err(ScanTaskError::scan)?
                                .ok_or(ScanTaskError::scan("a cut batch is no longer lent"))?;
                            // Computations before `active` have already consumed this batch.
                            let selected = lent_selection([&*filter, &*late], fused);
                            with_computed(&batch, computing, |batch| {
                                combines.feed(batch, selected)
                            })
                            .map_err(ScanTaskError::scan)?;
                            break 'scan Ok(Action::Progress);
                        }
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
    /// for a dictionary past the scanner's, for the rows its top-k keeps, or for a batch's
    /// text. Until it is answered the task does nothing.
    pub fn growth(&self) -> Option<&[u8]> {
        match &self.output {
            _ if self.source.growth().is_some() => self.source.growth(),
            Output::Rows(rows) => rows.growing(),
            Output::Combine(_) => None,
        }
    }

    /// The host granted the growth the task asked for, or refused it, which fails the task.
    pub fn grown(&mut self, ok: bool) -> Result<(), ScanTaskError> {
        if self.source.growth().is_some() {
            return self.source.grown(ok).map_err(ScanTaskError::scan);
        }
        match &mut self.output {
            Output::Rows(rows) => rows.room.answer(ok).map_err(ScanTaskError::scan),
            Output::Combine(_) => Err(ScanTaskError::scan("a growth answered with none asked for")),
        }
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
        let written = match &mut self.output {
            Output::Rows(rows) => rows.sink.write(port, out).map(Written::Bytes),
            Output::Combine(combines) => {
                // Forwarded rows are read where they lie: the batch is still lent, with the
                // columns computed for it, which an aggregate may read.
                let mut views = emptied_views(mem::take(&mut self.views));
                let batch = match combines.needs_rows(port) {
                    true => self
                        .source
                        .lent(&mut views)
                        .map_err(ScanTaskError::scan)?
                        .map(|(batch, _)| batch),
                    false => None,
                };
                let written = match batch {
                    Some(batch) => with_computed(&batch, &mut self.computing, |batch| {
                        combines.write(port, out, Some(batch))
                    }),
                    None => combines.write(port, out, None),
                };
                self.views = emptied_views(views);
                written
            }
        };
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
        match &self.output {
            Output::Rows(_) => wcol_aggregate::CombineStats::default(),
            Output::Combine(combines) => combines.stats(),
        }
    }

    /// The scan's keying: empty when the scan sends rows rather than frames.
    pub fn keying_stats(&self) -> super::KeyingStats {
        match &self.output {
            Output::Rows(_) => super::KeyingStats::default(),
            Output::Combine(combines) => combines.keying_stats(),
        }
    }

    /// Where the task's time has gone so far: natively, 0 in Wasm.
    pub fn timings(&self) -> Timings {
        let ns = self.source.source_ns();
        match &self.output {
            Output::Rows(_) => {
                let mut t = self.timings;
                t.decompress = ns.decompress;
                t.decode = ns.decode;
                t
            }
            Output::Combine(combines) => {
                let mut t = combines.timings();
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
        match &self.output {
            Output::Rows(rows) => rows.sink.ports(),
            Output::Combine(combines) => combines.ports(),
        }
    }
}

#[cfg(feature = "kmeans")]
impl ScanTask {
    /// The k-means its rows load into (`RowSend::Resident`), which the host drives by
    /// command once the scan has finished.
    pub fn resident(&self) -> Option<&crate::tasks::iterative::ResidentExec> {
        match &self.output {
            Output::Rows(rows) => rows.sink.resident(),
            Output::Combine(_) => None,
        }
    }

    pub fn resident_mut(&mut self) -> Option<&mut crate::tasks::iterative::ResidentExec> {
        match &mut self.output {
            Output::Rows(rows) => rows.sink.resident_mut(),
            Output::Combine(_) => None,
        }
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

/// The longest frame a scan of `program` cannot cut, which its output slots must hold: its
/// widest combine's frame of one group ([`combine::least_frame_bytes`]). Row frames are cut to
/// any slot.
pub fn least_frame_bytes(program: &ScanProgram) -> Result<usize, ScanTaskError> {
    program
        .output
        .combines()
        .iter()
        .try_fold(0, |most, combine| {
            let least = combine::least_frame_bytes(combine, &program.catalog)
                .map_err(ScanTaskError::Combine)?;
            Ok(most.max(least))
        })
}

/// Everything a scan of `program` holds, the floor a host reserves, with its pool's `outputs`
/// slots: its source ([`source_bytes`]) and its room for a batch's column views
/// ([`views_bytes`]); the scanner's ([`scan_bytes`]: its reads, pages, dictionaries and
/// strings, and a rows output's dictionary copy and row ids); its residual filter's
/// ([`residual_bytes`]); each combine's table ([`Combiner::bytes_for`]), keying
/// ([`combine::keying_bytes`]) and least first key parts ([`combine::least_bytes`]); or a rows
/// output's rows ([`row_output_bytes`]); and the decoded program itself, held while the task
/// opens ([`ScanProgram::heap_bytes`]).
pub fn task_bytes(
    program: &ScanProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the scan's floor is larger than memory");
    let unscannable = |err: Unscannable| ScanTaskError::open(err.to_string());
    let footer = program.footer().map_err(unscannable)?;
    let computed = computed_bytes(program, &footer)?;
    let residual = residual_bytes(program, &footer)?;
    let scanner = scan_bytes(
        &footer,
        &program.source.scan,
        program.batch_rows as usize,
        program.output.dictionaries(),
    )
    .map_err(unscannable)?
    .checked_add(source_bytes(&program.source, &footer))
    .and_then(|bytes| bytes.checked_add(program.heap_bytes()))
    // A batch lends each column the scan reads, and its row ids if it has them; one that
    // computes columns lends it again with them.
    .and_then(|bytes| {
        let lent = footer.columns.len() + usize::from(footer.row_id.is_some());
        bytes.checked_add(views_bytes(lent))
    })
    .and_then(|bytes| bytes.checked_add(computed))
    .and_then(|bytes| bytes.checked_add(residual))
    .ok_or_else(too_large)?;
    let rows = match &program.output {
        ScanOutput::Rows(rows) => {
            let batch_rows = program.batch_rows as usize;
            let config = scan_config(&program.source.scan, footer.columns.len(), batch_rows);
            row_output_bytes(rows, batch_rows, config.string_bytes).ok_or_else(too_large)?
        }
        ScanOutput::Combine(_) => 0,
    };
    let tables = program
        .output
        .combines()
        .iter()
        .try_fold(0usize, |sum, combine| {
            let config = combine::config(combine, &program.catalog, slots.output)
                .map_err(ScanTaskError::Combine)?;
            let table = Combiner::bytes_for(&config)
                .map_err(|err| ScanTaskError::Combine(Unsupported::Config(err)))?;
            let keying = combine::keying_bytes(&config, program.batch_rows as usize);
            let least = combine.smallest.map_or(0, combine::least_bytes);
            sum.checked_add(table)
                .and_then(|sum| sum.checked_add(keying))
                .and_then(|sum| sum.checked_add(least))
                .ok_or_else(too_large)
        })?;
    slots
        .output
        .checked_mul(outputs)
        .and_then(|slots| {
            slots
                .checked_add(scanner)?
                .checked_add(tables)?
                .checked_add(rows)
        })
        .ok_or_else(too_large)
}

/// Bytes a copied row takes in each column at most, besides its strings: its value or
/// dictionary id, its null byte and its string offset, eight bytes each.
const ROW_VALUE_BYTES: usize = 24;
/// Bytes a batch of copied rows takes in each column besides its values: the column, its
/// vectors and its dictionary handle.
const BATCH_COLUMN_BYTES: usize = 128;

/// The most `batches` batches holding `rows` copied rows in all take, `columns` columns each,
/// besides their strings (`OwnedWcolBatch`): what a floor counts for rows a task holds.
fn rows_bytes(batches: usize, rows: usize, columns: usize) -> Option<usize> {
    let values = rows.checked_mul(ROW_VALUE_BYTES)?;
    let headers = batches.checked_mul(BATCH_COLUMN_BYTES)?;
    values.checked_add(headers)?.checked_mul(columns)
}

/// What a scan's computed columns besides its row ids hold ([`Computing::bytes_for`]), and
/// its room for a batch's views with them.
fn computed_bytes(program: &ScanProgram, footer: &ScanFooter) -> Result<usize, ScanTaskError> {
    let after = computed_after_filter(program);
    if after.is_empty() {
        return Ok(0);
    }
    let lent = footer.columns.len() + usize::from(footer.row_id.is_some()) + after.len();
    let held = Computing::bytes_for(&after, computed_limits(program));
    Ok(held.saturating_add(views_bytes(lent)))
}

/// What a scan's scanner gives its computed columns.
fn computed_limits(program: &ScanProgram) -> Limits {
    let batch_rows = program.batch_rows as usize;
    let config = scan_config(&program.source.scan, 0, batch_rows);
    Limits {
        batch_rows,
        dictionary_bytes: config.dictionary_bytes,
        // A batch's values of a text column are lent from one page, or packed in its strings.
        text_bytes: config.page_bytes.max(config.string_bytes),
    }
}

/// What a scan's residual filters hold, of the predicates its scanner does not fuse
/// ([`split_fusion`]), each as a `CASE`'s does ([`BatchFilter::bytes_for`]): its mask, a byte
/// for each entry of the dictionary each predicate last tested, and each IN's compiled list;
/// and the predicates themselves, copied from the program, while they compile. The scanner
/// charges a dictionary of `n` entries at least `4n` bytes of its room.
fn residual_bytes(program: &ScanProgram, footer: &ScanFooter) -> Result<usize, ScanTaskError> {
    let split =
        split_fusion(program, &footer.columns, footer.row_id).map_err(ScanTaskError::open)?;
    if split.remaining.is_empty() {
        return Ok(0);
    }
    let batch_rows = program.batch_rows as usize;
    let config = scan_config(&program.source.scan, footer.columns.len(), batch_rows);
    let entries = config.dictionary_bytes / 4;
    let copied = predicates_bytes(&split.remaining);
    Ok(early_and_late(program, split.remaining)
        .iter()
        .filter(|predicates| !predicates.is_empty())
        .map(|predicates| BatchFilter::bytes_for(predicates, batch_rows, entries))
        .fold(copied, usize::saturating_add))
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

/// What a scan holds of its source as it runs, sized from its parts: its row groups' chunks
/// and its claim units as its program has them, the footer it reads them by
/// (`groups_footer`), each row group's chunk of each of its columns: 48 KiB for a scan of one
/// column of full hits' 226 row groups, 76 KiB for two; and their footer bounds, if a bound
/// may skip row groups by them ([`skipping_bytes`]).
fn source_bytes(source: &ScanSource, footer: &ScanFooter) -> usize {
    let groups = source.groups.len();
    let chunks: usize = source.groups.iter().map(|group| group.chunks.len()).sum();
    let unit_groups: usize = source
        .claim_units
        .iter()
        .map(|unit| unit.row_groups.len())
        .sum();
    let program = groups * size_of::<IngestGroup>()
        + chunks * size_of::<IngestGroupChunk>()
        + source.claim_units.len() * size_of::<ClaimUnit>()
        + unit_groups * size_of::<u32>();
    // A footer row group's rows and its row group in the file, and its chunks.
    let read = groups * (size_of::<u64>() + size_of::<u32>())
        + groups * footer.columns.len() * size_of::<Chunk>();
    program + read + skipping_bytes(&source.groups, footer.columns.len())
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
    let held = match &rows.top_k {
        None => batch,
        Some(top) => {
            let n = usize::try_from(top.n).ok()?;
            TopKOp::bytes_for(n, top.keys.len())?
                .checked_add(rows_bytes(1, 0, columns)?)?
                .checked_add(top_k_room(n, columns)?)?
        }
    };
    let send = match &rows.send {
        RowSend::Parquet { .. } => parquet_sink_bytes(batch)?,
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

/// The room a top-k of `n` rows of `columns` columns starts with, in its scan's floor: the
/// rows with no strings, each a batch of its own, kept and copied once at the end. A top-k
/// whose rows need more asks its host as it keeps them ([`Offered::Needs`]).
fn top_k_room(n: usize, columns: usize) -> Option<usize> {
    rows_bytes(n, n, columns)?.checked_mul(2)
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
        match output {
            Output::Rows(rows) => rows.take(batch, selected),
            Output::Combine(combines) => combines.begin(batch, selected),
        }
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

/// `f` of `batch` with the columns `computing` last filled for it: of `batch` itself when the
/// scan computes none, so it pays one check a batch.
fn with_computed<T>(
    batch: &WcolBatch<'_>,
    computing: &mut Option<Box<Computing>>,
    f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
) -> WcolResult<T> {
    match computing {
        None => f(batch),
        Some(computing) => computing.with(batch, f),
    }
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

impl Output {
    fn pending_port(&self) -> Option<u32> {
        match self {
            Output::Rows(rows) => rows.sink.pending_port(),
            Output::Combine(combines) => combines.pending_port(),
        }
    }

    fn end(&mut self) -> WcolResult<()> {
        match self {
            Output::Rows(rows) => rows.end(),
            Output::Combine(combines) => {
                combines.end();
                Ok(())
            }
        }
    }

    /// Close the frames a combine left open for more forwarded rows.
    fn close(&mut self) {
        match self {
            Output::Rows(_) => {}
            Output::Combine(combines) => combines.close(),
        }
    }

    fn bound(&self) -> Option<Predicate> {
        match self {
            Output::Rows(rows) => rows.bound(),
            Output::Combine(combines) => combines.bound(),
        }
    }
}

impl Combines {
    fn open(
        combines: &[super::program::Combine],
        catalog: &[CatalogColumn],
        slot_bytes: usize,
        batch_rows: usize,
    ) -> Result<Self, Unsupported> {
        if combines.is_empty() {
            return Err(Unsupported::Invalid(
                "a scan combine has no computations".into(),
            ));
        }
        let mut items = Vec::with_capacity(combines.len());
        let mut base = 0u32;
        for combine in combines {
            let mut item = CombineOutput::open(combine, catalog, slot_bytes, batch_rows)?;
            item.set_port_base(base);
            base += combine.partitions;
            items.push(item);
        }
        Ok(Self {
            items,
            active: 0,
            bounded: None,
        })
    }

    /// The smallest groups' bound on their first key part, for the scanner to drop the rows
    /// past it ([`super::combine::Least`]).
    fn bound(&self) -> Option<Predicate> {
        let value = self.items.first()?.least()?.bound()?;
        Some(Predicate::Compare {
            column: self.bounded?,
            op: CmpOp::LtEq,
            value: Literal::Int(value),
        })
    }

    /// Whether the current batch is still lent: `items[active]` stopped in it, and it and the
    /// computations after it have rows of it left. [`Self::feed`] leaves the first that stops
    /// active.
    fn holding(&self) -> bool {
        self.items
            .get(self.active)
            .is_some_and(CombineOutput::resuming)
    }

    fn pending_port(&self) -> Option<u32> {
        self.items.iter().find_map(CombineOutput::pending_port)
    }

    fn ports(&self) -> u32 {
        self.items.iter().map(CombineOutput::ports).sum()
    }

    fn item(&mut self, port: u32) -> Result<&mut CombineOutput, String> {
        self.items
            .iter_mut()
            .find(|item| (item.port_base()..item.port_base() + item.ports()).contains(&port))
            .ok_or_else(|| format!("no computation writes port {port}"))
    }

    fn needs_rows(&mut self, port: u32) -> bool {
        self.item(port).is_ok_and(|item| item.needs_rows())
    }

    fn write(
        &mut self,
        port: u32,
        out: &mut [u8],
        batch: Option<&WcolBatch<'_>>,
    ) -> WcolResult<Written> {
        self.item(port)?.write(port, out, batch)
    }

    fn end(&mut self) {
        for item in &mut self.items {
            item.end();
        }
    }

    fn close(&mut self) {
        for item in &mut self.items {
            item.close();
        }
    }

    fn stats(&self) -> wcol_aggregate::CombineStats {
        let mut stats = wcol_aggregate::CombineStats::default();
        for item in &self.items {
            stats.absorb(item.stats());
        }
        stats
    }

    fn keying_stats(&self) -> super::KeyingStats {
        let mut stats = super::KeyingStats::default();
        for item in &self.items {
            stats.absorb(item.keying_stats());
        }
        stats
    }

    fn timings(&self) -> Timings {
        let mut timings = Timings::default();
        for item in &self.items {
            timings.absorb(item.timings());
        }
        timings
    }

    /// Feed `batch`'s rows that `words` selects (mask words; all without) to every computation.
    fn begin(&mut self, batch: &WcolBatch<'_>, words: Option<&[u32]>) -> WcolResult<()> {
        self.active = 0;
        self.feed(batch, words)
    }

    /// Feed `batch`, by the same `words` as it began with, to `items[active]` and those after.
    fn feed(&mut self, batch: &WcolBatch<'_>, words: Option<&[u32]>) -> WcolResult<()> {
        let passed = match words {
            None => batch.row_count as u64,
            Some(w) => w.iter().map(|word| u64::from(word.count_ones())).sum(),
        };
        loop {
            let item = &mut self.items[self.active];
            if item.resuming() {
                item.resume(batch)?;
            } else {
                item.take_words(batch, words, passed)?;
            }
            if item.resuming() {
                return Ok(());
            }
            if self.active + 1 >= self.items.len() {
                self.active = 0;
                return Ok(());
            }
            self.active += 1;
        }
    }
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
) -> Result<FusionSplit, String> {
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
            return Err(format!("filter column {column} is not in the catalog"));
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
            rows: None,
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
            if let Some(top) = &rows.top_k {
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
    let SortTarget::Column(column) = rows.top_k.as_ref()?.keys.first()?.target else {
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

impl RowOutput {
    /// Open `rows`, its frames at most `slot_bytes`; a batch's text has `string_bytes` of room
    /// before it asks for more, as its floor counts.
    fn open(
        rows: &Rows,
        catalog: &[CatalogColumn],
        slot_bytes: usize,
        string_bytes: usize,
        bounded: Option<u32>,
    ) -> Result<Self, ScanTaskError> {
        let columns = ProjectOp::from_columns(rows.columns.clone()).map_err(ScanTaskError::open)?;
        let (top_k, room) = match &rows.top_k {
            None => (None, string_bytes),
            Some(top) => {
                let keys = top
                    .keys
                    .iter()
                    .map(RowSortKey::of)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(ScanTaskError::open)?;
                let n = usize::try_from(top.n)
                    .map_err(|_| ScanTaskError::open(format!("top-k {} does not fit", top.n)))?;
                let room = top_k_room(n, rows.columns.len())
                    .ok_or_else(|| ScanTaskError::open(format!("top-k {n} does not fit")))?;
                (Some(TopKOp::new(keys, n)), room)
            }
        };
        let sink = RowSink::open(&rows.send, &rows.columns, catalog, slot_bytes)
            .map_err(ScanTaskError::open)?;
        Ok(Self {
            columns,
            top_k,
            room: Room::new(room),
            stopped: None,
            bounded,
            sink,
            views: Vec::new(),
        })
    }

    /// The top-k's bound on its planned column, for the scanner to drop the rows that fail it.
    fn bound(&self) -> Option<Predicate> {
        let column = self.bounded?;
        let mut bound = self.top_k.as_ref()?.bound()?;
        bound.set_column(column);
        Some(bound)
    }

    /// The growth it waits for, encoded.
    fn growing(&self) -> Option<&[u8]> {
        self.room.asking()
    }

    /// Whether it stopped in the lent batch for room, and goes on in it.
    fn holding(&self) -> bool {
        self.stopped.is_some()
    }

    /// The program's columns of `batch`'s rows that `selected` keeps (mask words; all
    /// without): to the top-k, which copies those it keeps, or copied once and queued as
    /// frames.
    fn take(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> WcolResult<()> {
        self.offer_from(batch, selected, 0)
    }

    /// Go on in `batch`, where it stopped in it for room, by the same `selected` as it took the
    /// batch.
    fn offer(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> WcolResult<()> {
        let from = self.stopped.take().ok_or("no batch to go on in")?;
        self.offer_from(batch, selected, from)
    }

    /// Take `batch`'s rows that `selected` keeps from row `from`, or stop there, asking its
    /// host for room: a top-k where a row it keeps needs more than it has, and a copy before
    /// it copies text its room cannot hold ([`OwnedWcolBatch::text_bytes`], as many times
    /// over as its sink holds it, [`RowSink::text_copies`]).
    fn offer_from(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        from: usize,
    ) -> WcolResult<()> {
        let (top_k, room) = (&mut self.top_k, self.room.bytes());
        let copies = self.sink.text_copies();
        let mut columns = emptied_views(mem::take(&mut self.views));
        let offered = self
            .columns
            .select(batch, &mut columns)
            .and_then(|view| match top_k {
                Some(op) => op
                    .push_batch(&view, selected, room, from)
                    .map(|offered| (offered, None)),
                None => match OwnedWcolBatch::text_bytes(&view, selected).saturating_mul(copies) {
                    bytes if bytes > room => Ok((Offered::Needs { bytes, row: 0 }, None)),
                    _ => OwnedWcolBatch::from_view(&view, selected)
                        .map(|rows| (Offered::All, Some(rows))),
                },
            });
        self.views = emptied_views(columns);
        let (offered, copied) = offered?;
        if let Offered::Needs { bytes, row } = offered {
            self.room.ask(bytes);
            self.stopped = Some(row);
        }
        copied.map_or(Ok(()), |rows| self.send(rows))
    }

    /// The top-k's rows, if any, then the end of every stream.
    fn end(&mut self) -> WcolResult<()> {
        if let Some(batch) = self
            .top_k
            .as_mut()
            .map(TopKOp::finish)
            .transpose()?
            .flatten()
        {
            self.send(batch)?;
        }
        self.sink.end()
    }

    fn send(&mut self, batch: OwnedWcolBatch) -> WcolResult<()> {
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.sink.push(batch)
    }
}

#[cfg(test)]
mod tests;
