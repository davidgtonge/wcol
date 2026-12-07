//! The scan task (`docs/scan-task.md`): scanner v2's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::{to_ir, Predicate};
use wcol_engine::for_v2::query::{BatchFilter, SelectionMask};
use wcol_engine::for_v2::rows::{ProjectOp, TopKOp};
use wcol_engine::for_v2::stream::{OwnedWcolBatch, WcolBatch};

use super::combine::{self, CombineOutput};
use super::program::{Rows, ScanOutput, ScanProgram};
use super::source::{Next, ParquetScanV2};
use super::timings::{since, tick, Timings};
use crate::port_budget::{port_bytes, OUTPUT_SLOTS};
use crate::reducer_v2::Unsupported;
use crate::row_sink::RowSink;

/// What the task needs of its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Read `length` bytes of `source` at `offset`, or a claim from `CLAIM_SOURCE`, and give
    /// them back with [`ScanTask::complete_read`]. The task offers each read once.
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
    /// Every byte the task sends has been taken.
    Finished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanTaskError {
    /// A combine v2 cannot run: its schema, or a combiner its budget or slots cannot hold.
    Combine(Unsupported),
    /// The program cannot open: its filter, its top-k or its source.
    Open(String),
    /// The scan failed: a read, the scanner, or the output.
    Scan(String),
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
    source: ParquetScanV2,
    filter: Option<BatchFilter>,
    output: Output,
    phase: Phase,
    timings: Timings,
}

/// Each output is boxed: they differ in size by more than clippy's `large_enum_variant` allows,
/// whichever is larger.
enum Output {
    Rows(Box<RowOutput>),
    Combine(Box<CombineOutput>),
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
    sink: RowSink,
}

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ScanTask>();
};

impl ScanTask {
    /// Open `program`, its output ports' slots `slot_bytes` each: a combine's frames are at
    /// most a slot.
    pub fn open(program: &ScanProgram, slot_bytes: usize) -> Result<Self, ScanTaskError> {
        let catalog = &program.catalog;
        let batch_rows = program.batch_rows as usize;
        let output = match &program.output {
            ScanOutput::Rows(rows) => Output::Rows(Box::new(RowOutput::open(rows, catalog)?)),
            ScanOutput::Combine(combine) => Output::Combine(Box::new(
                CombineOutput::open(combine, catalog, slot_bytes, batch_rows)
                    .map_err(ScanTaskError::Combine)?,
            )),
        };
        let filter = filter(&program.filter, catalog).map_err(ScanTaskError::Open)?;
        let source = ParquetScanV2::open(&program.source, catalog, batch_rows)
            .map_err(ScanTaskError::Open)?;
        Ok(Self {
            source,
            filter,
            output,
            phase: Phase::Scanning,
            timings: Timings::default(),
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
                self.output.end().map_err(ScanTaskError::Scan)?;
                self.phase = Phase::Ended;
                Ok(Action::Progress)
            }
            Phase::Scanning => {
                let Self {
                    source,
                    filter,
                    output,
                    phase,
                    timings,
                } = self;
                let mut views = Vec::new();
                if let Output::Combine(combine) = output {
                    if combine.resuming() {
                        let batch = source
                            .lent(&mut views)
                            .map_err(ScanTaskError::Scan)?
                            .ok_or(ScanTaskError::Scan("a cut batch is no longer lent".into()))?;
                        // Its rows are keyed and its selection kept: the filter is not run again.
                        combine.resume(&batch).map_err(ScanTaskError::Scan)?;
                        return Ok(Action::Progress);
                    }
                }
                let started = tick();
                let next = source.next(&mut views).map_err(ScanTaskError::Scan)?;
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
                    Next::Rows(batch) => {
                        take(
                            &batch,
                            filter.as_mut(),
                            timings,
                            |batch, selection| match output {
                                Output::Rows(rows) => rows.take(batch, selection),
                                Output::Combine(combine) => combine.take(batch, selection),
                            },
                        )?;
                        Ok(Action::Progress)
                    }
                    Next::Stepped => Ok(Action::Progress),
                    Next::Wait => Ok(Action::Wait),
                    Next::Done => {
                        *phase = Phase::Scanned;
                        Ok(Action::Progress)
                    }
                }
            }
        }
    }

    /// The host read the next of `ticket`'s bytes: all of them, or a part.
    pub fn complete_read(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), ScanTaskError> {
        self.source
            .complete_read(ticket, bytes)
            .map_err(ScanTaskError::Scan)
    }

    /// The host gave up on `ticket`: a claim is asked again, and a read fails the scan.
    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), ScanTaskError> {
        self.source.cancel_read(ticket).map_err(ScanTaskError::Scan)
    }

    /// Write what waits for `port` into `out`: rows as much as fits, the rest waiting; a
    /// combine's frame whole, or nothing when `out` might not hold it.
    pub fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, ScanTaskError> {
        let started = tick();
        let written = match &mut self.output {
            Output::Rows(rows) => rows.sink.write(port, out),
            Output::Combine(combine) => combine.write(port, out),
        };
        self.timings.write += since(started);
        written.map_err(ScanTaskError::Scan)
    }

    /// Where the task's time has gone so far: natively, 0 in Wasm.
    pub fn timings(&self) -> Timings {
        let (build, merge) = match &self.output {
            Output::Rows(_) => (self.timings.build, 0),
            Output::Combine(combine) => combine.timings(),
        };
        Timings {
            build,
            merge,
            ..self.timings
        }
    }

    /// The output ports the task writes: one, one per range, or one per partition.
    pub fn ports(&self) -> u32 {
        match &self.output {
            Output::Rows(rows) => rows.sink.ports(),
            Output::Combine(combine) => combine.ports(),
        }
    }
}

/// Whether the task can run `program` on the slots a host gives its ports
/// ([`OUTPUT_SLOTS`]). The planner asks before it encodes a program, so a job the task
/// cannot run fails planning.
pub fn check(program: &ScanProgram) -> Result<(), ScanTaskError> {
    match &program.output {
        ScanOutput::Rows(_) => Ok(()),
        ScanOutput::Combine(c) => {
            let slot_bytes = port_bytes(OUTPUT_SLOTS, c.partitions as usize);
            combine::config(c, &program.catalog, slot_bytes)
                .map(drop)
                .map_err(ScanTaskError::Combine)
        }
    }
}

/// `batch`'s rows that `filter` keeps, to `output`. A row output's time counts as build; a
/// combine counts its own.
fn take(
    batch: &WcolBatch<'_>,
    filter: Option<&mut BatchFilter>,
    timings: &mut Timings,
    output: impl FnOnce(&WcolBatch<'_>, Option<&SelectionMask>) -> Result<(), String>,
) -> Result<(), ScanTaskError> {
    let started = tick();
    let selection = filter
        .map(|filter| filter.selection(batch))
        .transpose()
        .map_err(ScanTaskError::Scan)?;
    timings.filter += since(started);
    let started = tick();
    let taken = output(batch, selection.as_ref());
    timings.build += since(started);
    taken.map_err(ScanTaskError::Scan)
}

impl Output {
    fn pending_port(&self) -> Option<u32> {
        match self {
            Output::Rows(rows) => rows.sink.pending_port(),
            Output::Combine(combine) => combine.pending_port(),
        }
    }

    fn end(&mut self) -> Result<(), String> {
        match self {
            Output::Rows(rows) => rows.end(),
            Output::Combine(combine) => {
                combine.end();
                Ok(())
            }
        }
    }
}

/// The program's filter, or none: an empty filter passes every row, so it is not run.
fn filter(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
) -> Result<Option<BatchFilter>, String> {
    if predicates.is_empty() {
        return Ok(None);
    }
    BatchFilter::from_predicates(&to_ir::predicates(predicates)?, catalog)?
        .ok_or_else(|| "the filter is not supported by the batch kernel".to_string())
        .map(Some)
}

impl RowOutput {
    fn open(rows: &Rows, catalog: &[CatalogColumn]) -> Result<Self, ScanTaskError> {
        let columns = ProjectOp::from_columns(rows.columns.clone()).map_err(ScanTaskError::Open)?;
        let top_k = rows
            .top_k
            .as_ref()
            .map(|top| {
                let keys = top
                    .keys
                    .iter()
                    .map(to_ir::sort_key)
                    .collect::<Result<Vec<_>, _>>()?;
                let n =
                    usize::try_from(top.n).map_err(|_| format!("top-k {} does not fit", top.n))?;
                Ok(TopKOp::new(keys, n))
            })
            .transpose()
            .map_err(ScanTaskError::Open)?;
        let sink =
            RowSink::open(&rows.send, &rows.columns, catalog).map_err(ScanTaskError::Open)?;
        Ok(Self {
            columns,
            top_k,
            sink,
        })
    }

    /// The program's columns of `batch`'s rows that `selection` keeps: to the top-k, which
    /// copies those it keeps, or copied once and queued as frames.
    fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        selection: Option<&SelectionMask>,
    ) -> Result<(), String> {
        let mut columns = Vec::new();
        let view = self.columns.select(batch, &mut columns)?;
        match self.top_k.as_mut() {
            Some(top_k) => top_k.push_batch(&view, selection),
            None => self.send(OwnedWcolBatch::from_view(&view, selection)?),
        }
    }

    /// The top-k's rows, if any, then the end of every stream.
    fn end(&mut self) -> Result<(), String> {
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

    fn send(&mut self, batch: OwnedWcolBatch) -> Result<(), String> {
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.sink.push(batch)
    }
}

#[cfg(test)]
mod tests;
