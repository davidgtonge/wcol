//! The scan task (`docs/scan-task.md`): scanner v2's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::{to_ir, Predicate};
use wcol_engine::for_v2::query::BatchFilter;
use wcol_engine::for_v2::rows::{ProjectOp, RowBatchWcsEgress, TopKOp};
use wcol_engine::for_v2::stream::{OwnedWcolBatch, WcolBatch};

use super::program::{RowSend, Rows, ScanOutput, ScanProgram};
use super::source::{Next, ParquetScanV2};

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
    /// An output this task cannot send yet (`docs/scan-task.md`, steps 3 and 4).
    NotBuilt(&'static str),
    /// The program cannot open: its filter, its top-k or its source.
    Open(String),
    /// The scan failed: a read, the scanner, or the output.
    Scan(String),
}

impl fmt::Display for ScanTaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotBuilt(output) => write!(f, "the scan task cannot send {output} yet"),
            Self::Open(why) => write!(f, "the scan task cannot open: {why}"),
            Self::Scan(why) => write!(f, "the scan task failed: {why}"),
        }
    }
}

impl std::error::Error for ScanTaskError {}

pub struct ScanTask {
    source: ParquetScanV2,
    filter: Option<BatchFilter>,
    rows: RowOutput,
    phase: Phase,
}

/// Where the task is: the source sends batches, then the output ends, then its last bytes go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Scanning,
    Scanned,
    Ended,
}

/// `Rows → Coordinator`: the program's columns of each batch's selected rows, or the top-k
/// of them, as row frames on port 0.
struct RowOutput {
    columns: ProjectOp,
    top_k: Option<TopKOp>,
    egress: RowBatchWcsEgress,
}

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ScanTask>();
};

impl ScanTask {
    pub fn open(program: &ScanProgram) -> Result<Self, ScanTaskError> {
        let rows = RowOutput::open(sent_rows(&program.output)?)?;
        let filter = filter(&program.filter, &program.catalog).map_err(ScanTaskError::Open)?;
        let batch_rows = program.batch_rows as usize;
        let source = ParquetScanV2::open(&program.source, &program.catalog, batch_rows)
            .map_err(ScanTaskError::Open)?;
        Ok(Self {
            source,
            filter,
            rows,
            phase: Phase::Scanning,
        })
    }

    /// Make at most one scanner step, or move the output on. Output waiting for a port goes
    /// before the next batch, so at most one batch's frames are held.
    pub fn step(&mut self) -> Result<Action, ScanTaskError> {
        if self.rows.egress.has_pending_output() {
            return Ok(Action::Write { port: 0 });
        }
        match self.phase {
            Phase::Ended => Ok(Action::Finished),
            Phase::Scanned => {
                self.rows.end().map_err(ScanTaskError::Scan)?;
                self.phase = Phase::Ended;
                Ok(Action::Progress)
            }
            Phase::Scanning => {
                let Self {
                    source,
                    filter,
                    rows,
                    phase,
                } = self;
                let mut views = Vec::new();
                match source.next(&mut views).map_err(ScanTaskError::Scan)? {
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
                        rows.take(&batch, filter.as_mut())
                            .map_err(ScanTaskError::Scan)?;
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

    /// Write what waits for `port` into `out`, as much as fits; the rest waits.
    pub fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, ScanTaskError> {
        if port != 0 {
            return Err(ScanTaskError::Scan(format!(
                "the scan sends no port {port}"
            )));
        }
        self.rows
            .egress
            .poll_write(out)
            .map_err(|err| ScanTaskError::Scan(err.to_string()))
    }
}

/// The rows `output` sends, if this task can send them yet: so far, rows to the coordinator.
/// The planner asks before it encodes a program, so a job it cannot run fails planning.
pub fn sent_rows(output: &ScanOutput) -> Result<&Rows, ScanTaskError> {
    match output {
        ScanOutput::Rows(rows) => match rows.send {
            RowSend::Coordinator => Ok(rows),
            RowSend::Ranges { .. } => Err(ScanTaskError::NotBuilt("rows to ranges")),
            RowSend::Parquet { .. } => Err(ScanTaskError::NotBuilt("rows to Parquet")),
        },
        ScanOutput::Combine(_) => Err(ScanTaskError::NotBuilt("partial states to reducers")),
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
    fn open(rows: &Rows) -> Result<Self, ScanTaskError> {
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
        Ok(Self {
            columns,
            top_k,
            egress: RowBatchWcsEgress::new(),
        })
    }

    /// The program's columns of `batch`'s rows that pass `filter`: to the top-k, which copies
    /// those it keeps, or copied once and queued as frames.
    fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        filter: Option<&mut BatchFilter>,
    ) -> Result<(), String> {
        let selection = filter.map(|filter| filter.selection(batch)).transpose()?;
        let mut columns = Vec::new();
        let view = self.columns.select(batch, &mut columns)?;
        match self.top_k.as_mut() {
            Some(top_k) => top_k.push_batch(&view, selection.as_ref()),
            None => self.send(OwnedWcolBatch::from_view(&view, selection.as_ref())?),
        }
    }

    /// The top-k's rows, if any, then the stream's end.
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
        self.egress.push_end().map_err(|err| err.to_string())
    }

    fn send(&mut self, batch: OwnedWcolBatch) -> Result<(), String> {
        if batch.row_count() == 0 {
            return Ok(());
        }
        self.egress.push_batch(batch).map_err(|err| err.to_string())
    }
}

#[cfg(test)]
mod tests;
