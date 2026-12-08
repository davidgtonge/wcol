//! The scan task (`docs/scan-task.md`): scanner v2's source, the program's filter and its
//! output, with no I/O. Each [`ScanTask::step`] says what the task needs; the host reads,
//! writes and calls again. Rows the filter drops are never copied.

use std::fmt;

use wcol_engine::for_v2::ir::{CatalogColumn, Predicate as IrPredicate};
use wcol_engine::for_v2::predicate::to_spec;
use wcol_engine::for_v2::program::{to_ir, Predicate, SortTarget};
use wcol_engine::for_v2::query::{BatchFilter, SelectionMask};
use wcol_engine::for_v2::rows::{ProjectOp, TopKOp};
use wcol_engine::for_v2::stream::{OwnedWcolBatch, WcolBatch};

use super::combine::{self, CombineOutput};
use super::program::{RowSend, Rows, ScanOutput, ScanProgram};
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
    residual_rows: u64,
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
    /// The current batch is still lent: `items[active]` has rows left, or later
    /// computations have not taken it yet.
    holding: bool,
    /// Residual batch-filter mask for the held batch. Fused bits stay in the scanner;
    /// `None` here means feed uses the lent fused slice, or every row when that is also `None`.
    selection: Option<SelectionMask>,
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
            ScanOutput::Combine(combines) => Output::Combine(Box::new(
                Combines::open(combines, catalog, slot_bytes, batch_rows)
                    .map_err(ScanTaskError::Combine)?,
            )),
        };
        let mut source = ParquetScanV2::open(&program.source, catalog, batch_rows)
            .map_err(ScanTaskError::Open)?;
        let filter = if program.filter.is_empty() {
            None
        } else if fusion_enabled() {
            let split =
                split_fusion(program, source.planned_columns()).map_err(ScanTaskError::Open)?;
            if !split.fused.specs.is_empty() {
                source
                    .set_fusion(split.fused)
                    .map_err(ScanTaskError::Open)?;
            }
            if split.remaining.is_empty() {
                None
            } else {
                Some(
                    BatchFilter::from_predicates(&split.remaining, catalog)
                        .map_err(ScanTaskError::Open)?
                        .ok_or_else(|| {
                            ScanTaskError::Open(
                                "the remaining filter is not supported by the batch kernel".into(),
                            )
                        })?,
                )
            }
        } else {
            filter(&program.filter, catalog).map_err(ScanTaskError::Open)?
        };
        Ok(Self {
            source,
            filter,
            output,
            phase: Phase::Scanning,
            timings: Timings::default(),
            residual_rows: 0,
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
                    residual_rows,
                } = self;
                let mut views = Vec::new();
                if let Output::Combine(combines) = output {
                    if combines.holding {
                        let (batch, fused) = source
                            .lent(&mut views)
                            .map_err(ScanTaskError::Scan)?
                            .ok_or(ScanTaskError::Scan("a cut batch is no longer lent".into()))?;
                        // The filter is not run again: residual bits are kept, fused bits
                        // stay pinned in the scanner, and computations before `active`
                        // have already consumed this batch.
                        combines.feed(&batch, fused).map_err(ScanTaskError::Scan)?;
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
                    Next::Rows(batch, fused) => {
                        if filter.is_some() {
                            *residual_rows += batch.row_count as u64;
                        }
                        take(&batch, fused, filter.as_mut(), timings, output)?;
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
            Output::Combine(combines) => {
                // Forwarded rows are read where they lie: the batch is still lent.
                let mut views = Vec::new();
                let batch = match combines.needs_rows(port) {
                    true => self
                        .source
                        .lent(&mut views)
                        .map_err(ScanTaskError::Scan)?
                        .map(|(batch, _)| batch),
                    false => None,
                };
                combines.write(port, out, batch.as_ref())
            }
        };
        self.timings.write += since(started);
        written.map_err(ScanTaskError::Scan)
    }

    /// Encoding-level kernel coverage, including residual batch-filter rows.
    pub fn counters(&self) -> wcol_scanner_v2::Counters {
        let mut counters = self.source.counters();
        counters.residual_rows += self.residual_rows;
        counters
    }

    /// What the scan reserved, by part, and the most of each it has held.
    pub fn memory(&self) -> super::ScanMemory {
        self.source.memory()
    }

    /// Combiner traffic: empty when the scan sends rows rather than frames.
    pub fn combine_stats(&self) -> wcol_reducer_v2::CombineStats {
        match &self.output {
            Output::Rows(_) => wcol_reducer_v2::CombineStats::default(),
            Output::Combine(combines) => combines.stats(),
        }
    }

    /// Dictionary-native keying: empty when the scan sends rows rather than frames.
    pub fn keying_stats(&self) -> super::KeyingStats {
        match &self.output {
            Output::Rows(_) => super::KeyingStats::default(),
            Output::Combine(combines) => combines.keying_stats(),
        }
    }

    /// Logical bytes written at copy boundaries. Allocation policy is unchanged.
    pub fn copy_stats(&self) -> super::CopyStats {
        let counters = self.counters();
        let keying = self.keying_stats();
        let combine = self.combine_stats();
        super::CopyStats {
            decompressed_bytes: counters.decompressed_bytes,
            materialized_bytes: counters.materialized_bytes,
            key_bytes_constructed: keying.key_bytes_constructed,
            key_bytes_retained: None,
            frame_bytes_emitted: combine.bytes_emitted,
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

    /// The output ports the task writes: one, one per range, or one per partition.
    pub fn ports(&self) -> u32 {
        match &self.output {
            Output::Rows(rows) => rows.sink.ports(),
            Output::Combine(combines) => combines.ports(),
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

/// `batch`'s rows that `filter` keeps, to `output`. A row output's time counts as build; a
/// combine counts its own. Fused bits are borrowed from the scanner; a residual filter
/// materializes one mask, the AND of those bits and its predicates.
fn take(
    batch: &WcolBatch<'_>,
    fused_words: Option<&[u32]>,
    filter: Option<&mut BatchFilter>,
    timings: &mut Timings,
    output: &mut Output,
) -> Result<(), ScanTaskError> {
    let started = tick();
    let residual = match filter {
        None => None,
        Some(filter) => Some(match fused_words {
            Some(words) => filter
                .and_words(batch, words)
                .map_err(ScanTaskError::Scan)?,
            None => filter.selection(batch).map_err(ScanTaskError::Scan)?,
        }),
    };
    timings.filter += since(started);
    let started = tick();
    let taken = match output {
        Output::Rows(rows) => {
            let mask = match residual {
                Some(mask) => Some(mask),
                None => fused_words
                    .map(|words| SelectionMask::from_words(batch.row_count, words.to_vec())),
            };
            rows.take(batch, mask.as_ref())
        }
        Output::Combine(combines) => combines.begin(batch, fused_words, residual),
    };
    timings.build += since(started);
    taken.map_err(ScanTaskError::Scan)
}

impl Output {
    fn pending_port(&self) -> Option<u32> {
        match self {
            Output::Rows(rows) => rows.sink.pending_port(),
            Output::Combine(combines) => combines.pending_port(),
        }
    }

    fn end(&mut self) -> Result<(), String> {
        match self {
            Output::Rows(rows) => rows.end(),
            Output::Combine(combines) => {
                combines.end();
                Ok(())
            }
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
            holding: false,
            selection: None,
        })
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
    ) -> Result<usize, String> {
        self.item(port)?.write(port, out, batch)
    }

    fn end(&mut self) {
        for item in &mut self.items {
            item.end();
        }
    }

    fn stats(&self) -> wcol_reducer_v2::CombineStats {
        let mut stats = wcol_reducer_v2::CombineStats::default();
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

    fn begin(
        &mut self,
        batch: &WcolBatch<'_>,
        fused: Option<&[u32]>,
        residual: Option<SelectionMask>,
    ) -> Result<(), String> {
        self.active = 0;
        self.holding = true;
        self.selection = residual;
        self.feed(batch, fused)
    }

    fn feed(&mut self, batch: &WcolBatch<'_>, fused: Option<&[u32]>) -> Result<(), String> {
        let words = self
            .selection
            .as_ref()
            .and_then(SelectionMask::words)
            .or(fused);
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
                self.holding = true;
                return Ok(());
            }
            if self.active + 1 >= self.items.len() {
                self.holding = false;
                self.active = 0;
                self.selection = None;
                return Ok(());
            }
            self.active += 1;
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

fn fusion_enabled() -> bool {
    match std::env::var("WCOL_SCAN_FUSION") {
        Ok(value) => !matches!(value.as_str(), "0" | "off" | "false" | "no"),
        Err(_) => true,
    }
}

struct FusionSplit {
    fused: wcol_scanner_v2::Fusion,
    remaining: Vec<IrPredicate>,
}

/// The scanner accepts the predicates it can evaluate; the rest stay on [`BatchFilter`].
/// Output requirements decide materialize; accepted predicates decide filter.
///
/// A predicate whose column is not among `planned` is not a missing scan: row ids are filled
/// after decode and never appear in the Parquet footer. Those stay on [`BatchFilter`], which
/// runs once the lent batch includes them.
fn split_fusion(program: &ScanProgram, planned: &[u32]) -> Result<FusionSplit, String> {
    let ir = to_ir::predicates(&program.filter)?;
    let needed = needed_catalog_ids(&program.output);
    let mut specs = Vec::with_capacity(ir.len());
    let mut spec_from_ir = Vec::with_capacity(ir.len());
    let mut remaining = Vec::new();
    for (i, predicate) in ir.iter().enumerate() {
        let mut spec = to_spec(predicate);
        let catalog_id = spec.column();
        if program.catalog.get(catalog_id as usize).is_none() {
            return Err(format!("filter column {catalog_id} is not in the catalog"));
        }
        let Some(planned_idx) = planned.iter().position(|&id| id == catalog_id) else {
            remaining.push(predicate.clone());
            continue;
        };
        spec.set_column(planned_idx as u32);
        specs.push(spec);
        spec_from_ir.push(i);
    }
    let meta: Vec<wcol_scanner_v2::ColumnMeta> = planned
        .iter()
        .map(|&catalog_id| {
            let col = &program.catalog[catalog_id as usize];
            wcol_scanner_v2::ColumnMeta {
                kind: match col.physical {
                    6 | 7 => wcol_scanner_v2::ColumnKind::Text,
                    _ => wcol_scanner_v2::ColumnKind::Number,
                },
                physical: col.physical,
            }
        })
        .collect();
    let plan = wcol_scanner_v2::plan_fusion(&specs, &meta);
    let mut fused_slots = vec![false; planned.len()];
    let mut residual_slots = vec![false; planned.len()];
    for &i in &plan.residual {
        remaining.push(ir[spec_from_ir[i]].clone());
        residual_slots[specs[i].column() as usize] = true;
    }
    for spec in &plan.accepted {
        fused_slots[spec.column() as usize] = true;
    }
    let mut roles = vec![wcol_scanner_v2::ColumnRole::Materialize; planned.len()];
    for (i, &catalog_id) in planned.iter().enumerate() {
        let materialize = needed.iter().any(|&id| id == catalog_id) || residual_slots[i];
        roles[i] = wcol_scanner_v2::ColumnRole::from_usage(materialize, fused_slots[i]);
    }
    Ok(FusionSplit {
        fused: wcol_scanner_v2::Fusion {
            roles,
            specs: plan.accepted,
        },
        remaining,
    })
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
                RowSend::Coordinator => {}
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
