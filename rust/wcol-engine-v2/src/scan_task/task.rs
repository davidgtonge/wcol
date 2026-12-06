//! The scan task (`docs/scan-task.md`): scanner v2's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::{to_ir, Predicate};
use wcol_engine::for_v2::query::BatchFilter;
use wcol_engine::for_v2::rows::{
    sink_columns, split_owned_batch, BatchPartitionPlan, ParquetEncode, ParquetEncodeConfig,
    PartitionedParquetEncode, ProjectOp, RangePartitionPlan, RowBatchWcsEgress, TopKOp,
};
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

/// `Rows`: the program's columns of each batch's selected rows, or the top-k of them, sent
/// where the program says.
struct RowOutput {
    columns: ProjectOp,
    top_k: Option<TopKOp>,
    sink: RowSink,
}

/// Where rows go (`RowSend`), each holding what waits for its ports. Each writes the bytes
/// the engine's host writes for the same fragment, so the tasks downstream read them as they
/// do today.
enum RowSink {
    /// Row frames on port 0.
    Coordinator(RowBatchWcsEgress),
    /// Row frames tagged with their range, one port per range. A range no row reaches sends
    /// nothing, not even its end: its port just finishes.
    Ranges {
        plan: BatchPartitionPlan,
        ports: Vec<RangePort>,
    },
    /// Parquet bytes on port 0: one file, or `partitioned.rs`'s frames for several.
    Parquet {
        file: ParquetFile,
        bytes: Vec<u8>,
        sent: usize,
    },
}

struct RangePort {
    egress: RowBatchWcsEgress,
    opened: bool,
}

enum ParquetFile {
    One(ParquetEncode),
    Partitioned(PartitionedParquetEncode),
}

impl ParquetFile {
    fn push_rows(&mut self, batch: &OwnedWcolBatch) -> Result<(), String> {
        match self {
            Self::One(encode) => encode.push_rows(batch),
            Self::Partitioned(encode) => encode.push_rows(batch),
        }
    }

    fn finish(&mut self) -> Result<(), String> {
        match self {
            Self::One(encode) => encode.finish_file(),
            Self::Partitioned(encode) => encode.finish(),
        }
    }

    fn take_output(&mut self, out: &mut Vec<u8>) {
        match self {
            Self::One(encode) => encode.take_output(out),
            Self::Partitioned(encode) => encode.take_output(out),
        }
    }
}

/// The engine's sink's limit, which a task would reach only past 8,192 row groups.
const MAX_ROW_GROUPS: usize = 8_192;

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ScanTask>();
};

impl ScanTask {
    pub fn open(program: &ScanProgram) -> Result<Self, ScanTaskError> {
        let rows = RowOutput::open(sent_rows(&program.output)?, &program.catalog)?;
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
        if let Some(port) = self.rows.sink.pending_port() {
            return Ok(Action::Write { port });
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
        self.rows.sink.write(port, out).map_err(ScanTaskError::Scan)
    }

    /// The output ports the task writes: one, or one per range.
    pub fn ports(&self) -> u32 {
        self.rows.sink.ports()
    }
}

/// The rows `output` sends, if this task can send them yet: every row output, not partial
/// states. The planner asks before it encodes a program, so a job it cannot run fails
/// planning.
pub fn sent_rows(output: &ScanOutput) -> Result<&Rows, ScanTaskError> {
    match output {
        ScanOutput::Rows(rows) => Ok(rows),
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

impl RowSink {
    /// The sink for `send`, writing catalog `columns`: the program's, in order.
    fn open(send: &RowSend, columns: &[u32], catalog: &[CatalogColumn]) -> Result<Self, String> {
        Ok(match send {
            RowSend::Coordinator => Self::Coordinator(RowBatchWcsEgress::new()),
            RowSend::Ranges { keys, splits } => {
                let partitions = u32::try_from(splits.len() + 1)
                    .map_err(|_| format!("{} range splits do not fit", splits.len()))?;
                let splits = splits
                    .iter()
                    .map(|split| split.iter().cloned().map(Some).collect())
                    .collect();
                let plan = RangePartitionPlan::new(keys.clone(), partitions, splits)?;
                Self::Ranges {
                    plan: BatchPartitionPlan::Range(plan),
                    ports: (0..partitions)
                        .map(|_| RangePort {
                            egress: RowBatchWcsEgress::new(),
                            opened: false,
                        })
                        .collect(),
                }
            }
            RowSend::Parquet {
                row_group_rows,
                partition_columns,
            } => {
                let config = ParquetEncodeConfig {
                    max_row_group_rows: *row_group_rows as usize,
                    max_row_groups: MAX_ROW_GROUPS,
                };
                let sink = sink_columns(catalog, columns)?;
                let file = if partition_columns.is_empty() {
                    ParquetFile::One(ParquetEncode::open_typed(sink, config)?)
                } else {
                    ParquetFile::Partitioned(PartitionedParquetEncode::open(
                        sink,
                        columns,
                        partition_columns,
                        config,
                    )?)
                };
                Self::Parquet {
                    file,
                    bytes: Vec::new(),
                    sent: 0,
                }
            }
        })
    }

    fn ports(&self) -> u32 {
        match self {
            Self::Ranges { ports, .. } => ports.len() as u32,
            Self::Coordinator(_) | Self::Parquet { .. } => 1,
        }
    }

    fn push(&mut self, batch: OwnedWcolBatch) -> Result<(), String> {
        match self {
            Self::Coordinator(egress) => egress.push_batch(batch).map_err(|err| err.to_string()),
            Self::Ranges { plan, ports } => {
                for (part, (rows, port)) in split_owned_batch(plan, &batch)?
                    .into_iter()
                    .zip(ports.iter_mut())
                    .enumerate()
                {
                    if rows.row_count() == 0 {
                        continue;
                    }
                    port.egress
                        .push_batch_partition(rows, part as u32)
                        .map_err(|err| err.to_string())?;
                    port.opened = true;
                }
                Ok(())
            }
            Self::Parquet { file, bytes, .. } => {
                file.push_rows(&batch)?;
                file.take_output(bytes);
                Ok(())
            }
        }
    }

    fn end(&mut self) -> Result<(), String> {
        match self {
            Self::Coordinator(egress) => egress.push_end().map_err(|err| err.to_string()),
            Self::Ranges { ports, .. } => {
                for (part, port) in ports.iter_mut().enumerate() {
                    if port.opened {
                        port.egress
                            .push_end_partition(part as u32)
                            .map_err(|err| err.to_string())?;
                    }
                }
                Ok(())
            }
            Self::Parquet { file, bytes, .. } => {
                file.finish()?;
                file.take_output(bytes);
                Ok(())
            }
        }
    }

    /// The first port with bytes waiting.
    fn pending_port(&self) -> Option<u32> {
        match self {
            Self::Coordinator(egress) => egress.has_pending_output().then_some(0),
            Self::Ranges { ports, .. } => ports
                .iter()
                .position(|port| port.egress.has_pending_output())
                .map(|port| port as u32),
            Self::Parquet { bytes, sent, .. } => (*sent < bytes.len()).then_some(0),
        }
    }

    fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, String> {
        match self {
            Self::Coordinator(egress) if port == 0 => {
                egress.poll_write(out).map_err(|err| err.to_string())
            }
            Self::Ranges { ports, .. } if (port as usize) < ports.len() => ports[port as usize]
                .egress
                .poll_write(out)
                .map_err(|err| err.to_string()),
            Self::Parquet { bytes, sent, .. } if port == 0 => {
                let n = (bytes.len() - *sent).min(out.len());
                out[..n].copy_from_slice(&bytes[*sent..*sent + n]);
                *sent += n;
                if *sent == bytes.len() {
                    bytes.clear();
                    *sent = 0;
                }
                Ok(n)
            }
            _ => Err(format!("the scan sends no port {port}")),
        }
    }
}

#[cfg(test)]
mod tests;
