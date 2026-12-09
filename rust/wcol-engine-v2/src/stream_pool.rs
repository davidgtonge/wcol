//! Fixed input mailboxes and logical output ports (up to 128 each, see below)
//! backed by one bounded egress buffer per logical output port.

use crate::finalise::{
    decode_finalise_program, keep_partials, FinaliseError, FinaliseV2, Input, Rows, Streamed, Tail,
};
use crate::page_copy::PageCopy;
use crate::reducer_v2::ReducerV2;
use crate::row_sink::RowSink;
use crate::scan_task::program::decode_scan_program;
use crate::scan_task::task::{Action as TaskAction, ScanTask};
use crate::scan_task::timings::Timings;
use crate::scan_task::{CopyStats, KeyingStats};
use wcol_engine::for_v2::error::{WcolError, WcolResult};
use wcol_engine::for_v2::graph::{open_wcol_plan_shared, plan_operator, WcolSession};
use wcol_engine::for_v2::program::{
    decode_page_copy, OP_FINALISE_V2, OP_HASH_REDUCER_V2, OP_PAGE_COMPACT, OP_SCAN_V2,
};
use wcol_engine::for_v2::rows::ResidentExec;
use wcol_engine::for_v2::stream::Action;
use wcol_reducer_v2::stream::{self, StreamState};
use wcol_reducer_v2::{CombineStats, ReduceStats};

/// One task's combiner and reducer traffic, summed by the native host across a graph.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PipelineStats {
    pub combine: CombineStats,
    /// Dictionary-native keying: keys built versus id-tuple cache hits.
    pub keying: KeyingStats,
    /// Exclusive scan-task clocks, summed across scans.
    pub scan: Timings,
    pub reduce: ReduceStats,
    /// Reducer `NeedInput` polls that found no full slot.
    pub reduce_wait_polls: u64,
    /// Nanoseconds of those empty polls, included in the reducer's `step_time`.
    pub reduce_wait_ns: u64,
    /// Nanoseconds copying full input slots into the reducer.
    pub reduce_input_ns: u64,
    /// Nanoseconds copying reducer output into the slot.
    pub reduce_output_ns: u64,
    /// Logical copy-boundary bytes the scan observed.
    pub copy: CopyStats,
    /// Batches the scanner lent.
    pub batches: u64,
    /// Rows in those batches.
    pub batch_rows: u64,
    /// Peak live page-arena bytes across scans.
    pub page_arena_peak: u64,
    /// Scan memory reserved and held, each part's largest across scans.
    pub scan_memory: crate::scan_task::ScanMemory,
}

impl PipelineStats {
    pub fn absorb(&mut self, other: Self) {
        self.combine.absorb(other.combine);
        self.keying.absorb(other.keying);
        self.scan.absorb(other.scan);
        self.reduce.absorb(other.reduce);
        self.reduce_wait_polls += other.reduce_wait_polls;
        self.reduce_wait_ns += other.reduce_wait_ns;
        self.reduce_input_ns += other.reduce_input_ns;
        self.reduce_output_ns += other.reduce_output_ns;
        self.copy.absorb(other.copy);
        self.batches += other.batches;
        self.batch_rows += other.batch_rows;
        self.page_arena_peak = self.page_arena_peak.max(other.page_arena_peak);
        self.scan_memory = self.scan_memory.larger(other.scan_memory);
    }
}

/// Streams one pool task may take in or send out: the most scans one reducer reads, and the
/// most reducers one scan feeds. The host splits fixed buffer totals across the ports
/// (`port-budget.ts`), so widening a job does not grow a task's memory.
pub const MAX_STREAM_INPUT_PORTS: usize = 128;
pub const MAX_STREAM_OUTPUT_PORTS: usize = 128;

/// Status bits [`StreamPoolSession::step`] returns (the Wasm host reads the same bits).
pub const STEP_PROGRESS: u32 = 1;
pub const STEP_RUNNABLE: u32 = 2;
pub const STEP_FINISHED: u32 = 4;
pub const STEP_FAILED: u32 = 8;
pub const STEP_SPILL_EXEC: u32 = 16;
pub const STEP_RESIDENT_READY: u32 = 32;

struct SlotBuf {
    data: Box<[u8]>,
    len: usize,
}

impl SlotBuf {
    fn new(cap: usize) -> Self {
        Self {
            data: vec![0u8; cap].into_boxed_slice(),
            len: 0,
        }
    }
}

struct InPort {
    buf: SlotBuf,
    full: bool,
    ended: bool,
    absent: bool,
    writer_free: bool,
    end_notified: bool,
    absent_notified: bool,
}

struct OutPort {
    buf: SlotBuf,
    full: bool,
    len: usize,
}

enum Driver {
    Echo {
        cursor: usize,
    },
    Graph {
        host: Box<WcolSession>,
        finished: bool,
        /// Exposed ReadAt `(ticket, source, offset, len)`; all zero when none is pending.
        read_at: (u32, u16, u64, u32),
    },
    /// A hash reducer program run by reducer v2: its partials leave on output port 0.
    ReducerV2(Box<ReducerV2>),
    /// A v2 finaliser: its rows leave on output port 0.
    FinaliseV2(Box<FinaliseV2>),
    /// The v2 host's scan task (`docs/scan-task.md`).
    ScanV2(Box<Reading<ScanTask>>),
    /// The Parquet concat: the file's bytes leave on output port 0.
    PageCopy(Box<Reading<PageCopy>>),
}

/// A task that reads from the host and writes to its output ports, stepped by
/// [`StreamPoolSession::step_reading_ports`]: the scan task, or the page copy.
trait HostReader {
    fn step(&mut self) -> Result<TaskAction, String>;
    /// Bytes for `port`, as many as `out` holds; 0 when what waits might not fit.
    fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, String>;
    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> Result<(), String>;
}

impl HostReader for ScanTask {
    fn step(&mut self) -> Result<TaskAction, String> {
        ScanTask::step(self).map_err(|err| err.to_string())
    }

    fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, String> {
        ScanTask::write(self, port, out).map_err(|err| err.to_string())
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> Result<(), String> {
        ScanTask::complete_read(self, ticket, &bytes).map_err(|err| err.to_string())
    }
}

impl HostReader for PageCopy {
    fn step(&mut self) -> Result<TaskAction, String> {
        Ok(PageCopy::step(self))
    }

    fn write(&mut self, _port: u32, out: &mut [u8]) -> Result<usize, String> {
        Ok(PageCopy::write(self, out))
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> Result<(), String> {
        PageCopy::complete_read(self, ticket, bytes)
    }
}

struct Reading<T> {
    task: T,
    finished: bool,
    /// The read the task offers, `(ticket, source, offset, len)`, until the host takes it;
    /// all zero when none is offered.
    read_at: (u32, u16, u64, u32),
}

impl<T> Reading<T> {
    fn new(task: T) -> Box<Self> {
        Box::new(Self {
            task,
            finished: false,
            read_at: (0, 0, 0, 0),
        })
    }
}

pub struct StreamPoolSession {
    inputs: Vec<InPort>,
    outputs: Vec<OutPort>,
    driver: Driver,
    error: Option<WcolError>,
}

impl StreamPoolSession {
    pub fn open_echo(
        input_ports: u32,
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
    ) -> WcolResult<Self> {
        Self::open(
            input_ports,
            output_ports,
            input_bytes,
            output_bytes,
            Driver::Echo { cursor: 0 },
        )
    }

    pub fn open_graph(
        program: &[u8],
        scratch_capacity: usize,
        input_ports: u32,
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
        budget_share: u32,
    ) -> WcolResult<Self> {
        Self::validate_counts(input_ports, output_ports)?;
        let (op, mut body) = plan_operator(program)?;
        if op == OP_HASH_REDUCER_V2 {
            if output_ports == 0 {
                return Err(WcolError::from("reducer v2 needs an output port"));
            }
            let reducer = ReducerV2::open(&mut body, input_ports, budget_share)?;
            reducer.publish();
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::ReducerV2(Box::new(reducer)),
            );
        }
        if op == OP_FINALISE_V2 {
            if output_ports == 0 {
                return Err(WcolError::from("a v2 finaliser needs an output port"));
            }
            let finaliser = FinaliseV2::open(
                &decode_finalise_program(program)?,
                input_ports,
                budget_share,
            )?;
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::FinaliseV2(Box::new(finaliser)),
            );
        }
        if op == OP_SCAN_V2 {
            let program = decode_scan_program(&mut body)?;
            let task = ScanTask::open(&program, output_bytes as usize)
                .map_err(|err| WcolError::msg(err.to_string()))?;
            if task.ports() > output_ports {
                return Err(WcolError::msg(format!(
                    "the scan writes {} ports but the pool has {output_ports} output ports",
                    task.ports()
                )));
            }
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::ScanV2(Reading::new(task)),
            );
        }
        if op == OP_PAGE_COMPACT {
            if output_ports == 0 {
                return Err(WcolError::from("a page copy needs an output port"));
            }
            let copy = PageCopy::open(&decode_page_copy(&mut body)?).map_err(WcolError::msg)?;
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::PageCopy(Reading::new(copy)),
            );
        }
        let mut host = open_wcol_plan_shared(program, scratch_capacity, budget_share)?;
        if host.hash_partition_count() > output_ports {
            return Err(WcolError::msg(format!(
                "program writes {} hash partitions but the pool has {output_ports} output ports",
                host.hash_partition_count()
            )));
        }
        host.enable_direct_port_egress();
        Self::open(
            input_ports,
            output_ports,
            input_bytes,
            output_bytes,
            Driver::Graph {
                host: Box::new(host),
                finished: false,
                read_at: (0, 0, 0, 0),
            },
        )
    }

    fn open(
        input_ports: u32,
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
        driver: Driver,
    ) -> WcolResult<Self> {
        Self::validate_counts(input_ports, output_ports)?;
        let in_cap = input_bytes as usize;
        let out_cap = if output_ports == 0 {
            0
        } else {
            output_bytes as usize
        };
        Ok(Self {
            inputs: (0..input_ports as usize)
                .map(|_| InPort {
                    buf: SlotBuf::new(in_cap),
                    full: false,
                    ended: false,
                    absent: false,
                    writer_free: true,
                    end_notified: false,
                    absent_notified: false,
                })
                .collect(),
            outputs: (0..output_ports as usize)
                .map(|_| OutPort {
                    buf: SlotBuf::new(out_cap),
                    full: false,
                    len: 0,
                })
                .collect(),
            driver,
            error: None,
        })
    }

    fn validate_counts(input_ports: u32, output_ports: u32) -> WcolResult<()> {
        if input_ports as usize > MAX_STREAM_INPUT_PORTS {
            return Err(WcolError::msg(format!(
                "stream pool input port count exceeds {MAX_STREAM_INPUT_PORTS}"
            )));
        }
        if output_ports as usize > MAX_STREAM_OUTPUT_PORTS {
            return Err(WcolError::msg(format!(
                "stream pool output port count exceeds {MAX_STREAM_OUTPUT_PORTS}"
            )));
        }
        if input_ports == 0 && output_ports == 0 {
            return Err(WcolError::from("stream pool needs at least one port"));
        }
        Ok(())
    }

    fn publish_output(
        outputs: &mut [OutPort],
        port: usize,
        data: &[u8],
        error: &mut Option<WcolError>,
    ) -> bool {
        let Some(out) = outputs.get_mut(port) else {
            return false;
        };
        if out.full || out.buf.data.is_empty() {
            return false;
        }
        if data.len() > out.buf.data.len() {
            *error = Some(WcolError::from("output chunk exceeds slot capacity"));
            return false;
        }
        let n = data.len();
        out.buf.data[..n].copy_from_slice(data);
        out.buf.len = n;
        out.len = n;
        out.full = true;
        true
    }

    pub fn error(&self) -> Option<&str> {
        self.error.as_ref().map(WcolError::as_str)
    }

    /// Combiner and reducer counters this session observed. Empty for echo and graph drivers.
    pub fn pipeline_stats(&self) -> PipelineStats {
        match &self.driver {
            Driver::ScanV2(scan) => {
                let counters = scan.task.counters();
                PipelineStats {
                    combine: scan.task.combine_stats(),
                    keying: scan.task.keying_stats(),
                    scan: scan.task.timings(),
                    copy: scan.task.copy_stats(),
                    batches: counters.batches,
                    batch_rows: counters.batch_rows,
                    page_arena_peak: counters.page_arena_peak,
                    scan_memory: scan.task.memory(),
                    ..PipelineStats::default()
                }
            }
            Driver::ReducerV2(v2) => PipelineStats {
                reduce: v2.reducer.stats(),
                reduce_wait_polls: v2.wait_polls,
                reduce_wait_ns: v2.wait_ns,
                reduce_input_ns: v2.input_ns,
                reduce_output_ns: v2.output_ns,
                ..PipelineStats::default()
            },
            _ => PipelineStats::default(),
        }
    }

    pub fn input_ptr(&mut self, port: u32) -> *mut u8 {
        self.inputs
            .get_mut(port as usize)
            .map_or(std::ptr::null_mut(), |p| p.buf.data.as_mut_ptr())
    }

    pub fn input_free(&self, port: u32) -> u32 {
        self.inputs.get(port as usize).map_or(0, |p| {
            u32::from(p.writer_free && !p.full && !p.ended && !p.absent)
        })
    }

    pub fn input_commit(&mut self, port: u32, length: u32) -> WcolResult<()> {
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if p.full || p.ended || p.absent {
            return Err(WcolError::from("input slot busy or closed"));
        }
        if length == 0 || length as usize > p.buf.data.len() {
            return Err(WcolError::from("invalid input commit length"));
        }
        p.buf.len = length as usize;
        p.full = true;
        p.writer_free = false;
        Ok(())
    }

    pub fn input_end(&mut self, port: u32) -> WcolResult<()> {
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if p.full || p.ended || p.absent {
            return Err(WcolError::from("input slot busy or closed"));
        }
        p.ended = true;
        p.writer_free = false;
        Ok(())
    }

    pub fn input_absent(&mut self, port: u32) -> WcolResult<()> {
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if p.absent {
            return Ok(());
        }
        if p.full || p.ended {
            return Err(WcolError::from("input slot busy"));
        }
        p.absent = true;
        p.ended = true;
        p.writer_free = true;
        Ok(())
    }

    pub fn output_len(&self, port: u32) -> u32 {
        self.outputs
            .get(port as usize)
            .map_or(0, |p| if p.full { p.len as u32 } else { 0 })
    }

    pub fn output_ptr(&self, port: u32) -> *const u8 {
        let out = match self.outputs.get(port as usize) {
            Some(out) if out.full => out,
            _ => return std::ptr::null(),
        };
        out.buf.data.as_ptr()
    }

    /// What `port`'s full slot holds, until `output_release`: a native host's safe view of
    /// what `output_ptr` and `output_len` give the Wasm host.
    pub fn output(&self, port: u32) -> &[u8] {
        match self.outputs.get(port as usize) {
            Some(out) if out.full => &out.buf.data[..out.len],
            _ => &[],
        }
    }

    pub fn output_release(&mut self, port: u32) -> WcolResult<()> {
        let p = self
            .outputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid output port"))?;
        if !p.full {
            return Err(WcolError::from("output slot empty"));
        }
        p.buf.len = 0;
        p.full = false;
        p.len = 0;
        Ok(())
    }

    pub fn output_done(&self, port: u32) -> u32 {
        let Some(out) = self.outputs.get(port as usize) else {
            return 0;
        };
        if out.full {
            return 0;
        }
        match &self.driver {
            Driver::Graph { finished, host, .. } => {
                if host.resident_ready() {
                    return 1;
                }
                if !*finished {
                    return 0;
                }
                if host.hash_partition_count() > 0 {
                    let part = port as usize;
                    if part >= host.hash_partition_count() as usize {
                        return 1;
                    }
                    if out.full {
                        return 0;
                    }
                    if host.hash_opened(part) && host.hash_partition_has_pending_output(part) {
                        return 0;
                    }
                    return 1;
                }
                if port == 0 && !host.output().is_empty() {
                    return 0;
                }
                1
            }
            Driver::Echo { .. } => {
                if self.inputs.is_empty() {
                    return 0;
                }
                u32::from(self.is_finished())
            }
            // v2 finishes only once its last output is in the slot.
            Driver::ReducerV2(v2) => u32::from(v2.finished),
            Driver::FinaliseV2(f) => u32::from(f.finished()),
            Driver::ScanV2(scan) => u32::from(scan.finished),
            Driver::PageCopy(copy) => u32::from(copy.finished),
        }
    }

    pub fn step(&mut self, max_work: u32) -> u32 {
        if self.error.is_some() {
            return STEP_FAILED;
        }
        let (processed, spill_exec) = match &mut self.driver {
            Driver::Echo { cursor } => (
                Self::step_echo_ports(
                    &mut self.inputs,
                    &mut self.outputs,
                    &mut self.error,
                    max_work as usize,
                    cursor,
                ),
                false,
            ),
            Driver::Graph {
                host,
                finished,
                read_at,
            } => Self::step_graph_ports(
                &mut self.inputs,
                &mut self.outputs,
                &mut self.error,
                host,
                finished,
                read_at,
                max_work as usize,
            ),
            Driver::ReducerV2(v2) => Self::step_reducer_v2_ports(
                &mut self.inputs,
                &mut self.outputs,
                &mut self.error,
                v2,
                max_work as usize,
            ),
            Driver::FinaliseV2(f) => Self::step_finalise_v2_ports(
                &mut self.inputs,
                &mut self.outputs,
                &mut self.error,
                f,
                max_work as usize,
            ),
            Driver::ScanV2(scan) => (
                Self::step_reading_ports(&mut self.outputs, &mut self.error, scan, max_work)
                    + Self::step_resident(&mut self.error, scan),
                false,
            ),
            Driver::PageCopy(copy) => (
                Self::step_reading_ports(&mut self.outputs, &mut self.error, copy, max_work),
                false,
            ),
        };
        let mut status = 0;
        if spill_exec {
            status |= STEP_SPILL_EXEC;
        }
        if processed > 0 {
            status |= STEP_PROGRESS;
        }
        if self.error.is_some() {
            status |= STEP_FAILED;
        } else if self.resident_ready() {
            status |= STEP_RESIDENT_READY;
        } else if self.is_finished() {
            status |= STEP_FINISHED;
        } else {
            status |= STEP_RUNNABLE;
        }
        status
    }

    pub fn is_resident(&self) -> bool {
        self.scan_resident().is_some() || self.graph_host().is_some_and(|host| host.is_resident())
    }

    /// Loaded, with no command waiting. A scan's resident is loaded once the scan has finished.
    pub fn resident_ready(&self) -> bool {
        match &self.driver {
            Driver::ScanV2(scan) => {
                scan.finished && scan.task.resident().is_some_and(ResidentExec::ready)
            }
            _ => self.graph_host().is_some_and(|host| host.resident_ready()),
        }
    }

    pub fn resident_response(&self) -> &[u8] {
        match self.scan_resident() {
            Some(resident) => resident.response(),
            None => self
                .graph_host()
                .map_or(&[], |host| host.resident_response()),
        }
    }

    pub fn resident_command(&mut self, kind: u32, bytes: &[u8]) -> WcolResult<()> {
        if self.error.is_some() {
            return Err(WcolError::from("resident graph failed"));
        }
        if let Driver::ScanV2(scan) = &mut self.driver {
            let resident = scan
                .task
                .resident_mut()
                .ok_or_else(|| WcolError::from("the scan keeps no rows"))?;
            return resident.command(kind, bytes).map_err(WcolError::msg);
        }
        self.graph_host_mut()
            .ok_or_else(|| WcolError::from("not a graph session"))?
            .resident_command(kind, bytes)
    }

    fn scan_resident(&self) -> Option<&ResidentExec> {
        match &self.driver {
            Driver::ScanV2(scan) => scan.task.resident(),
            _ => None,
        }
    }

    /// A finished scan's resident runs the command the host queued: one unit of work, so an
    /// idle resident parks.
    fn step_resident(error: &mut Option<WcolError>, scan: &mut Reading<ScanTask>) -> u32 {
        if !scan.finished || error.is_some() {
            return 0;
        }
        let Some(resident) = scan.task.resident_mut().filter(|r| r.has_command()) else {
            return 0;
        };
        match resident.poll_command() {
            Ok(()) => 1,
            Err(err) => {
                *error = Some(WcolError::msg(err));
                0
            }
        }
    }

    fn is_finished(&self) -> bool {
        match &self.driver {
            Driver::Echo { .. } => {
                self.inputs.iter().all(|p| (p.ended || p.absent) && !p.full)
                    && self.outputs.iter().all(|p| !p.full)
            }
            Driver::Graph { finished, .. } => *finished,
            Driver::ReducerV2(v2) => v2.finished,
            Driver::FinaliseV2(f) => f.finished(),
            Driver::ScanV2(scan) => scan.finished,
            Driver::PageCopy(copy) => copy.finished,
        }
    }

    fn release_input_slot(inputs: &mut [InPort], port: usize) {
        if let Some(p) = inputs.get_mut(port) {
            p.full = false;
            p.buf.len = 0;
            p.writer_free = true;
        }
    }

    fn step_echo_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        max_work: usize,
        cursor: &mut usize,
    ) -> u32 {
        let count = inputs.len();
        if count == 0 {
            return 0;
        }
        let mut examined = 0;
        let mut processed = 0;
        while examined < count && processed < max_work {
            let port = (*cursor + examined) % count;
            examined += 1;
            let Some(input) = inputs.get_mut(port) else {
                continue;
            };
            if input.absent {
                if input.full {
                    Self::release_input_slot(inputs, port);
                    processed += 1;
                }
                continue;
            }
            if !input.full && input.ended {
                input.writer_free = true;
                continue;
            }
            if !input.full {
                continue;
            }
            if outputs.is_empty() {
                Self::release_input_slot(inputs, port);
                processed += 1;
                continue;
            }
            let dest = port % outputs.len();
            if outputs[dest].full {
                continue;
            }
            let data = &input.buf.data[..input.buf.len];
            if !Self::publish_output(outputs, dest, data, error) {
                continue;
            }
            Self::release_input_slot(inputs, port);
            processed += 1;
        }
        *cursor = (*cursor + examined) % count.max(1);
        processed as u32
    }

    fn step_graph_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        host: &mut WcolSession,
        finished: &mut bool,
        read_at: &mut (u32, u16, u64, u32),
        max_work: usize,
    ) -> (u32, bool) {
        let mut work: u32 = 0;
        for port in 0..inputs.len() {
            if work >= max_work as u32 {
                break;
            }
            let full = inputs.get(port).is_some_and(|p| p.full);
            if !full {
                continue;
            }
            let len = inputs[port].buf.len;
            let n = {
                let bytes = &inputs[port].buf.data[..len];
                match host.try_feed_input_port(port as u32, bytes) {
                    Ok(n) => n,
                    Err(e) => {
                        *error = Some(WcolError::msg(e.to_string()));
                        return (work, false);
                    }
                }
            };
            if n == 0 {
                continue;
            }
            if n > len {
                *error = Some(WcolError::from("ingress consumed past the mailbox"));
                return (work, false);
            }
            if n == len {
                Self::release_input_slot(inputs, port);
            } else {
                let buf = &mut inputs[port].buf;
                buf.data.copy_within(n..len, 0);
                buf.len = len - n;
            }
            work += 1;
        }
        for port in 0..inputs.len() {
            let Some(input) = inputs.get_mut(port) else {
                continue;
            };
            if input.absent && !input.full && !input.absent_notified {
                if let Err(e) = host.mark_input_absent(port as u32) {
                    *error = Some(WcolError::msg(e.to_string()));
                    return (work, false);
                }
                input.absent_notified = true;
            } else if input.ended && !input.full && !input.end_notified {
                if let Err(e) = host.end_input_port(port as u32) {
                    *error = Some(WcolError::msg(e.to_string()));
                    return (work, false);
                }
                input.end_notified = true;
            }
        }
        for _ in 0..max_work.saturating_sub(work as usize) {
            let action = host.poll();
            host.note_memory_growth(matches!(action, Action::Finished));
            match action {
                Action::NeedInput => {
                    // Ingress mailboxes still holding bytes means the graph is
                    // blocked on draining pending frames, not on new host input.
                    // Parking here leaves attachInput blocked on a full port.
                    if inputs.iter().any(|port| port.full) {
                        work = work.saturating_add(1);
                        continue;
                    }
                    break;
                }
                // Return to the host on Yield so Durable Objects can run RPCs
                // and the stream pool keeps STEP_PROGRESS (idle Yield loops
                // previously returned work=0 and stopped the advance loop).
                Action::Yield => {
                    work = work.saturating_add(1);
                    break;
                }
                Action::ReadAt => {
                    *read_at = host.read_at();
                    break;
                }
                Action::SpillExec => return (work, true),
                Action::Failed => {
                    let msg = host.error().unwrap_or("graph host failed");
                    *error = Some(WcolError::msg(msg.to_string()));
                    break;
                }
                Action::HaveOutput => {
                    if !Self::drain_host_output(outputs, error, host) {
                        break;
                    }
                    work += 1;
                }
                Action::Finished => {
                    *finished = true;
                    break;
                }
            }
        }
        (work, false)
    }

    /// Reducer v2's partials go to output port 0, a frame that does not fit what is left of
    /// the slot waiting for an empty one.
    fn step_reducer_v2_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        v2: &mut ReducerV2,
        max_work: usize,
    ) -> (u32, bool) {
        let out = &mut outputs[0];
        let to_port = |rest: &[u8]| {
            let room = out.buf.data.len() - out.len;
            if out.full || (rest.len() > room && out.len > 0) {
                out.full = true;
                return Ok(None);
            }
            match rest.len().min(room) {
                0 => Err(WcolError::from("reducer v2 output slot has no room")),
                n => {
                    out.buf.data[out.len..out.len + n].copy_from_slice(&rest[..n]);
                    out.len += n;
                    (out.buf.len, out.full) = (out.len, out.len == out.buf.data.len());
                    Ok(Some(n))
                }
            }
        };
        let stepped = Self::step_reducer_v2(inputs, error, v2, max_work, to_port);
        // v2 waits on the host, so the frames it has written go now.
        let out = &mut outputs[0];
        out.full |= out.len > 0;
        stepped
    }

    /// Step `v2` until it waits, spills or has done `max_work`, its output to `output`: the
    /// bytes it took of those offered, or `None` when it has no room yet. Returns the work done
    /// and whether a spill operation waits on the host.
    fn step_reducer_v2(
        inputs: &mut [InPort],
        error: &mut Option<WcolError>,
        v2: &mut ReducerV2,
        max_work: usize,
        mut output: impl FnMut(&[u8]) -> WcolResult<Option<usize>>,
    ) -> (u32, bool) {
        use wcol_reducer_v2::{step, Action as V2, Event};
        let mut work = 0;
        while work < max_work && !v2.finished && v2.spill.op_code() == 0 {
            let event = std::mem::replace(&mut v2.next, Event::Poll);
            let done = |moved: &mut usize, n: usize, len: usize, op| {
                *moved += n;
                (*moved == len).then(|| {
                    *moved = 0;
                    Event::Done(op)
                })
            };
            let result = match step(&mut v2.reducer, event) {
                V2::NeedInput => {
                    let started = std::time::Instant::now();
                    Self::next_reducer_v2_input(inputs, &mut v2.reducer).map(|event| match event {
                        Some(event) => {
                            v2.input_ns +=
                                u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            v2.next = event;
                            true
                        }
                        None => {
                            v2.wait_polls += 1;
                            v2.wait_ns +=
                                u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            false
                        }
                    })
                }
                V2::Output { op, bytes } => (|| {
                    let started = std::time::Instant::now();
                    if v2.emit.is_some() && v2.moved == 0 {
                        let pad = v2.emit.as_ref().unwrap();
                        v2.emitted = Some(
                            crate::reducer_v2::frames::project_frames(&pad.from, &pad.to, bytes)
                                .map_err(WcolError::msg)?,
                        );
                    }
                    let bytes_len = v2
                        .emitted
                        .as_ref()
                        .map(|emitted| emitted.len())
                        .unwrap_or(bytes.len());
                    let took = {
                        let bytes = v2.emitted.as_deref().unwrap_or(bytes);
                        output(&bytes[v2.moved..])?
                    };
                    v2.output_ns += u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    Ok(took
                        .inspect(|&n| {
                            if let Some(event) = done(&mut v2.moved, n, bytes_len, op) {
                                v2.next = event;
                                v2.emitted = None;
                            }
                        })
                        .is_some())
                })(),
                V2::Write { op, run, bytes } => {
                    v2.waiting = Some(op);
                    v2.spill.write(run, &bytes[v2.moved..]).map(|n| {
                        if let Some(event) = done(&mut v2.moved, n, bytes.len(), op) {
                            v2.next = event;
                        }
                        true
                    })
                }
                V2::Seal { op, run } => {
                    v2.waiting = Some(op);
                    v2.spill.seal(run).map(|()| true)
                }
                V2::Read {
                    op,
                    run,
                    offset,
                    buf,
                } => {
                    v2.waiting = Some(op);
                    v2.spill.read(run, offset, buf.len()).map(|()| true)
                }
                V2::Discard { op, run } => {
                    v2.spill.discard(run);
                    v2.next = Event::Done(op);
                    Ok(true)
                }
                V2::Finished => {
                    v2.finished = true;
                    Ok(true)
                }
                V2::Failed(e) => Err(WcolError::msg(format!("reducer v2 failed: {e:?}"))),
            };
            match result {
                Ok(true) => work += 1,
                Ok(false) => break,
                Err(e) => {
                    *error = Some(e);
                    break;
                }
            }
        }
        (work as u32, v2.spill.op_code() != 0)
    }

    /// A finaliser sends its queued rows to port 0 before it reads on, so it holds at most one
    /// batch of rows: a merge's whole output, or a stream's one frame. A merge reads by
    /// stepping its reducer, spill included; a stream, a frame at a time.
    fn step_finalise_v2_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        f: &mut FinaliseV2,
        max_work: usize,
    ) -> (u32, bool) {
        let (mut work, mut spill) = (0, false);
        while work < max_work && error.is_none() {
            let result = if f.tail.sink.pending_port().is_some() {
                Self::write_tail(&mut outputs[0], &mut f.tail.sink).map_err(WcolError::from)
            } else if f.ended {
                break;
            } else {
                match &mut f.input {
                    Input::Merge(m) if !m.v2.finished => {
                        let payloads = &mut m.payloads;
                        let keep = |bytes: &[u8]| {
                            keep_partials(payloads, bytes)
                                .map(|()| Some(bytes.len()))
                                .map_err(WcolError::from)
                        };
                        let (n, waits) =
                            Self::step_reducer_v2(inputs, error, &mut m.v2, max_work - work, keep);
                        work += n as usize;
                        spill = waits;
                        if waits || n == 0 {
                            break;
                        }
                        continue;
                    }
                    Input::Merge(m) => m.finish(&mut f.tail).map(|()| {
                        f.ended = true;
                        true
                    }),
                    Input::Stream(s) => match s.next(&mut f.tail) {
                        Ok(Streamed::Frame) => Ok(true),
                        Ok(Streamed::Ended) => {
                            f.ended = true;
                            Ok(true)
                        }
                        Ok(Streamed::NeedBytes) => Self::feed_stream(inputs, &mut s.stream),
                        Err(e) => Err(e),
                    },
                    Input::Rows(r) => Self::feed_rows(inputs, r, &mut f.tail, &mut f.ended),
                }
                .map_err(WcolError::from)
            };
            match result {
                Ok(true) => work += 1,
                Ok(false) => break,
                Err(e) => *error = Some(e),
            }
        }
        // The rows written so far go now.
        let out = &mut outputs[0];
        out.full |= out.len > 0;
        (work as u32, spill)
    }

    /// Write the tail's queued bytes into port 0's slot: whether any went.
    fn write_tail(out: &mut OutPort, sink: &mut RowSink) -> Result<bool, FinaliseError> {
        if out.full || out.len == out.buf.data.len() {
            out.full = true;
            return Ok(false);
        }
        let n = sink
            .write(0, &mut out.buf.data[out.len..])
            .map_err(FinaliseError::Tail)?;
        out.len += n;
        (out.buf.len, out.full) = (out.len, out.len == out.buf.data.len());
        Ok(n > 0)
    }

    /// A streaming finaliser's one port's bytes, or end, into its stream: whether there were
    /// any.
    fn feed_stream(inputs: &mut [InPort], stream: &mut StreamState) -> Result<bool, FinaliseError> {
        let failed = |e| FinaliseError::Stream(format!("{e:?}"));
        if inputs[0].full {
            let len = Self::take_input(inputs, 0, stream::spare(stream))
                .map_err(|e| FinaliseError::Stream(e.as_str().to_string()))?;
            return stream::commit(stream, len).map(|()| true).map_err(failed);
        }
        let input = &mut inputs[0];
        if input.ended && !input.end_notified {
            input.end_notified = true;
            match input.absent {
                true => stream::absent(stream).map_err(failed)?,
                false => stream::end(stream),
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// A row finaliser's next port's bytes, or end, decoded into `tail`: whether there were
    /// any. Its rows go to port 0 before the next, so it holds a slot's rows at most, unless a
    /// sort holds them. `ended` once every port has.
    fn feed_rows(
        inputs: &mut [InPort],
        rows: &mut Rows,
        tail: &mut Tail,
        ended: &mut bool,
    ) -> Result<bool, FinaliseError> {
        if let Some(port) = inputs.iter().position(|input| input.full) {
            let input = &inputs[port];
            rows.feed(port, &input.buf.data[..input.buf.len], tail)?;
            Self::release_input_slot(inputs, port);
            return Ok(true);
        }
        let Some(port) = inputs
            .iter()
            .position(|input| input.ended && !input.end_notified)
        else {
            return Ok(false);
        };
        inputs[port].end_notified = true;
        *ended = rows.end(port, tail)?;
        Ok(true)
    }

    /// v2 asks only once every open stream waits, so any port's bytes, or end, will do. An
    /// absent port is a producer that never opened its stream: it sent this reducer nothing.
    /// `None` when every port is waiting on the host.
    fn next_reducer_v2_input(
        inputs: &mut [InPort],
        reducer: &mut wcol_reducer_v2::Reducer,
    ) -> WcolResult<Option<wcol_reducer_v2::Event>> {
        use wcol_reducer_v2::{input_spare, Event};
        for port in 0..inputs.len() {
            if inputs[port].full {
                let len = Self::take_input(inputs, port, input_spare(reducer, port))?;
                return Ok(Some(Event::Input { stream: port, len }));
            }
            let input = &mut inputs[port];
            if input.ended && !input.end_notified {
                input.end_notified = true;
                let stream = port;
                return Ok(Some(if input.absent {
                    Event::InputAbsent { stream }
                } else {
                    Event::InputEnded { stream }
                }));
            }
        }
        Ok(None)
    }

    /// Copy what fits of `port`'s full slot into `spare`, releasing the slot once it is all
    /// taken: the bytes copied.
    fn take_input(inputs: &mut [InPort], port: usize, spare: &mut [u8]) -> WcolResult<usize> {
        let input = &mut inputs[port];
        let len = spare.len().min(input.buf.len);
        if len == 0 {
            return Err(WcolError::from("v2 has no room on a waiting stream"));
        }
        spare[..len].copy_from_slice(&input.buf.data[..len]);
        if len == input.buf.len {
            Self::release_input_slot(inputs, port);
        } else {
            input.buf.data.copy_within(len..input.buf.len, 0);
            input.buf.len -= len;
        }
        Ok(len)
    }

    /// Step the scan task until it waits on the host: for a read it offers, one in flight, or
    /// room in the output slot. Its frames are packed into port 0's slot while they fit, and
    /// whatever the slot holds is published when the step ends.
    fn step_reading_ports<T: HostReader>(
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        reading: &mut Reading<T>,
        max_work: u32,
    ) -> u32 {
        let mut work = 0;
        // An offered read stays offered until the host takes it (`take_read_at`).
        while work < max_work && !reading.finished && reading.read_at == (0, 0, 0, 0) {
            let action = match reading.task.step() {
                Ok(action) => action,
                Err(err) => {
                    *error = Some(WcolError::msg(err));
                    break;
                }
            };
            match action {
                TaskAction::Read {
                    ticket,
                    source,
                    offset,
                    length,
                } => {
                    reading.read_at = (ticket, source, offset, length);
                    work += 1;
                }
                TaskAction::Write { port } => {
                    let Some(out) = outputs.get_mut(port as usize) else {
                        *error = Some(WcolError::msg(format!(
                            "the task writes port {port}, which the pool lacks"
                        )));
                        break;
                    };
                    if out.full || out.len == out.buf.data.len() {
                        break;
                    }
                    match reading.task.write(port, &mut out.buf.data[out.len..]) {
                        // A frame that may not fit what is left goes in the next slot, as
                        // reducer v2's do.
                        Ok(0) if out.len > 0 => {
                            out.full = true;
                            break;
                        }
                        Ok(0) => {
                            *error =
                                Some(WcolError::from("the task wrote nothing to an empty slot"));
                            break;
                        }
                        Ok(n) => {
                            out.len += n;
                            work += 1;
                        }
                        Err(err) => {
                            *error = Some(WcolError::msg(err));
                            break;
                        }
                    }
                }
                TaskAction::Progress => work += 1,
                TaskAction::Wait => break,
                TaskAction::Finished => reading.finished = true,
            }
        }
        for out in outputs.iter_mut().filter(|out| !out.full && out.len > 0) {
            (out.buf.len, out.full) = (out.len, true);
        }
        work
    }

    fn drain_host_output(
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        host: &mut WcolSession,
    ) -> bool {
        if host.hash_partition_count() > 0 {
            let parts = host.hash_partition_count() as usize;
            for part in 0..parts {
                // `open_graph` checked the partition count against the output ports.
                let Some(out) = outputs.get_mut(part) else {
                    *error = Some(WcolError::from("hash partition has no output port"));
                    return false;
                };
                if out.buf.data.is_empty() {
                    return false;
                }
                if out.full || !host.hash_opened(part) {
                    continue;
                }
                let cap = out.buf.data.len();
                let n = match host.hash_write_partition(part, &mut out.buf.data[..cap]) {
                    Ok(n) => n,
                    Err(e) => {
                        *error = Some(WcolError::msg(e.to_string()));
                        return false;
                    }
                };
                if n == 0 {
                    continue;
                }
                if n > cap {
                    *error = Some(WcolError::from(
                        "hash partition write exceeded slot capacity",
                    ));
                    return false;
                }
                out.buf.len = n;
                out.len = n;
                out.full = true;
                return true;
            }
            return false;
        }
        if outputs.is_empty() || outputs[0].full || outputs[0].buf.data.is_empty() {
            return false;
        }
        let pending = host.output();
        if pending.is_empty() {
            return false;
        }
        // The graph ring can hold a full scratch buffer. Publish one slot and
        // leave the rest until the host drains this one.
        let n = pending.len().min(outputs[0].buf.data.len());
        if n == 0 {
            return false;
        }
        if !Self::publish_output(outputs, 0, &pending[..n], error) {
            return false;
        }
        if let Err(err) = host.consume_output(n) {
            *error = Some(err);
            return false;
        }
        true
    }

    pub fn read_at(&self) -> (u32, u16, u64, u32) {
        match &self.driver {
            Driver::Graph { read_at, .. } => *read_at,
            Driver::ScanV2(scan) => scan.read_at,
            Driver::PageCopy(copy) => copy.read_at,
            Driver::Echo { .. } | Driver::ReducerV2(_) | Driver::FinaliseV2(_) => (0, 0, 0, 0),
        }
    }

    pub fn complete_read_at(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        // Completion is by ticket and leaves the exposed slot alone: it may already
        // hold a newer request, which the host claims with `take_read_at`.
        let reading: Option<&mut dyn HostReader> = match &mut self.driver {
            Driver::ScanV2(scan) => Some(&mut scan.task),
            Driver::PageCopy(copy) => Some(&mut copy.task),
            _ => None,
        };
        if let Some(task) = reading {
            if let Err(message) = task.complete_read(ticket, bytes) {
                self.error = Some(WcolError::msg(message.clone()));
                return Err(WcolError::msg(message));
            }
            return Ok(());
        }
        let Driver::Graph { host, .. } = &mut self.driver else {
            return Err(WcolError::from("read_at on a session without a graph"));
        };
        if bytes.is_empty() {
            return Err(WcolError::from("read completion missing bytes"));
        }
        if let Err(err) = host.complete_read_bytes(ticket, bytes) {
            self.error = Some(WcolError::msg(err.to_string()));
            return Err(err);
        }
        Ok(())
    }

    /// The host has taken the exposed ReadAt; clear the slot so stepping can expose the
    /// next one while earlier reads are still in flight (bounded by the plan's fetch depth).
    pub fn take_read_at(&mut self) {
        match &mut self.driver {
            Driver::Graph { read_at, .. } => *read_at = (0, 0, 0, 0),
            Driver::ScanV2(scan) => scan.read_at = (0, 0, 0, 0),
            Driver::PageCopy(copy) => copy.read_at = (0, 0, 0, 0),
            Driver::Echo { .. } | Driver::ReducerV2(_) | Driver::FinaliseV2(_) => {}
        }
    }

    fn graph_host_mut(&mut self) -> Option<&mut WcolSession> {
        match &mut self.driver {
            Driver::Graph { host, .. } => Some(host),
            Driver::Echo { .. }
            | Driver::ReducerV2(_)
            | Driver::FinaliseV2(_)
            | Driver::ScanV2(_)
            | Driver::PageCopy(_) => None,
        }
    }

    fn graph_host(&self) -> Option<&WcolSession> {
        match &self.driver {
            Driver::Graph { host, .. } => Some(host),
            Driver::Echo { .. }
            | Driver::ReducerV2(_)
            | Driver::FinaliseV2(_)
            | Driver::ScanV2(_)
            | Driver::PageCopy(_) => None,
        }
    }

    /// The v2 reducer whose spill the host serves: a reducer's, or a merging finaliser's.
    fn v2_reducer(&self) -> Option<&ReducerV2> {
        match &self.driver {
            Driver::ReducerV2(v2) => Some(v2),
            Driver::FinaliseV2(f) => match &f.input {
                Input::Merge(m) => Some(&m.v2),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Echo { .. }
            | Driver::Graph { .. }
            | Driver::ScanV2(_)
            | Driver::PageCopy(_) => None,
        }
    }

    fn v2_reducer_mut(&mut self) -> Option<&mut ReducerV2> {
        match &mut self.driver {
            Driver::ReducerV2(v2) => Some(v2),
            Driver::FinaliseV2(f) => match &mut f.input {
                Input::Merge(m) => Some(&mut m.v2),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Echo { .. }
            | Driver::Graph { .. }
            | Driver::ScanV2(_)
            | Driver::PageCopy(_) => None,
        }
    }

    pub fn spill_op(&self) -> u8 {
        match self.v2_reducer() {
            Some(v2) => v2.spill.op_code(),
            None => self.graph_host().map(WcolSession::spill_op).unwrap_or(0),
        }
    }

    pub fn spill_append_bytes(&self) -> &[u8] {
        match self.v2_reducer() {
            Some(v2) => v2.spill.plan(),
            None => self
                .graph_host()
                .map_or(&[], WcolSession::spill_append_bytes),
        }
    }

    pub fn spill_run_upload_body(&self) -> &[u8] {
        match self.v2_reducer() {
            Some(v2) => v2.spill.part(),
            None => self
                .graph_host()
                .map_or(&[], WcolSession::spill_run_upload_body),
        }
    }

    /// Where the host writes the pending run read. For reducer v2 that is v2's own merge
    /// block, which its pending read action names again when polled.
    pub fn spill_run_read_slot(&mut self, len: usize) -> WcolResult<*mut u8> {
        match self.v2_reducer_mut() {
            Some(v2) => {
                if v2.spill.op_code() != wcol_engine::for_v2::spill::SPILL_OP_RUN_READ {
                    return Err(WcolError::from("run read slot with no pending run read"));
                }
                match wcol_reducer_v2::step(&mut v2.reducer, wcol_reducer_v2::Event::Poll) {
                    wcol_reducer_v2::Action::Read { buf, .. } if buf.len() == len => {
                        Ok(buf.as_mut_ptr())
                    }
                    _ => Err(WcolError::from(
                        "run read slot does not match the pending read",
                    )),
                }
            }
            None => self
                .graph_host_mut()
                .ok_or_else(|| WcolError::from("spill on echo session"))?
                .spill_run_read_slot(len),
        }
    }

    pub fn complete_spill(&mut self, ok: bool) -> WcolResult<()> {
        if let Some(v2) = self.v2_reducer_mut() {
            return v2.complete_spill(ok);
        }
        let Some(host) = self.graph_host_mut() else {
            return Err(WcolError::from("spill on echo session"));
        };
        host.complete_spill(ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_engine::for_v2::program::encode_wcs_partial_reduce_program;

    #[test]
    fn output_slot_pool_matches_logical_ports() {
        let one = StreamPoolSession::open_echo(1, 1, 64, 128).unwrap();
        assert_eq!(one.outputs.len(), 1);
        assert_eq!(one.outputs[0].buf.data.len(), 128);
        let many = StreamPoolSession::open_echo(1, 128, 64, 128).unwrap();
        assert_eq!(many.outputs.len(), 128);
        assert!(many.outputs.iter().all(|port| port.buf.data.len() == 128));
        assert!(StreamPoolSession::open_echo(1, 129, 64, 128).is_err());
        let none = StreamPoolSession::open_echo(1, 0, 64, 128).unwrap();
        assert!(none.outputs.is_empty());
    }

    #[test]
    fn partial_reduce_absent_port_notifies_host_once() {
        let program = encode_wcs_partial_reduce_program(2);
        let mut pool =
            StreamPoolSession::open_graph(&program, 256 * 1024, 2, 1, 64 * 1024, 128 * 1024, 1)
                .unwrap();
        pool.input_absent(0).unwrap();
        for _ in 0..32 {
            let status = pool.step(8);
            assert_eq!(status & STEP_FAILED, 0, "pool error: {:?}", pool.error());
        }
        assert!(pool.inputs[0].absent_notified);
    }

    #[test]
    fn echo_slow_output_does_not_block_other_ports() {
        let mut s = StreamPoolSession::open_echo(2, 2, 1024, 1024).unwrap();
        s.inputs[0].buf.data[0] = 1;
        s.input_commit(0, 1).unwrap();
        s.inputs[1].buf.data[0] = 2;
        s.input_commit(1, 1).unwrap();
        assert_eq!(s.step(10) & STEP_PROGRESS, STEP_PROGRESS);
        assert!(s.output_len(0) > 0);
        assert!(s.output_len(1) > 0);
        assert_eq!(s.step(10) & STEP_PROGRESS, 0);
        s.output_release(1).unwrap();
        s.inputs[1].buf.data[0] = 3;
        s.input_commit(1, 1).unwrap();
        assert_ne!(s.step(10) & STEP_PROGRESS, 0);
        assert_eq!(s.output_len(1), 1);
        assert!(s.outputs[0].full);
    }
}
