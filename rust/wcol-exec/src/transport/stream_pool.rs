//! Fixed input mailboxes and logical output ports (up to 128 each, see below)
//! backed by one bounded egress buffer per logical output port.

use crate::program::stream_program::{
    plan_operator, OP_FINALISE, OP_HASH_REDUCER, OP_PAGE_COMPACT, OP_SCAN,
};
use crate::program::types::CLAIM_TICKETS;
use crate::tasks::finalise::{
    decode_finalise_program, FinaliseError, FinaliseTask, Input, Rows, Streamed, Tail,
};
#[cfg(feature = "native")]
use crate::tasks::join::{decode_join_program, JoinAction, JoinTask};
use crate::tasks::page_copy::program::decode_page_copy;
use crate::tasks::page_copy::PageCopy;
use crate::tasks::reduce::{ReduceTask, Spill};
use crate::tasks::row_sink::RowSink;
use crate::tasks::row_spill::RowSpill;
use crate::tasks::scan::program::decode_scan_program;
use crate::tasks::scan::task::{Action as TaskAction, ScanTask, Written};
use crate::tasks::scan::timings::{since, tick, Timings};
use crate::tasks::scan::KeyingStats;
use crate::transport::spill::GrowPlan;
use crate::transport::spill::RunParts;
pub use wcol_aggregate::frame::Origin;
use wcol_aggregate::stream;
use wcol_aggregate::stream::StreamState;
use wcol_aggregate::{CombineStats, OutputFrame, ReduceStats};
use wcol_data::error::{WcolError, WcolResult};

/// One task's combiner and reducer traffic, summed by the native host across a graph.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PipelineStats {
    pub combine: CombineStats,
    /// The scans' keying: kept rows keyed, and keys written and hashed.
    pub keying: KeyingStats,
    /// Exclusive scan-task clocks, summed across scans.
    pub scan: Timings,
    pub reduce: ReduceStats,
    /// Reducer `NeedInput` polls that found no full slot.
    pub reduce_wait_polls: u64,
    /// Nanoseconds of those empty polls, included in the reducer's `step_time`.
    pub reduce_wait_ns: u64,
    /// Nanoseconds lending full input slots to the reducer, and taking them back.
    pub reduce_input_ns: u64,
    /// Nanoseconds encoding reducer output into the slot.
    pub reduce_output_ns: u64,
    /// Bytes a host copied into a scan's read buffer from a buffer of its own (copy 1): on
    /// Workers every byte a scan reads, from the JS heap into Wasm's; natively none, as reads
    /// land there.
    pub read_copy_bytes: u64,
    /// Bytes a task copied out of its input slots: frames a slot's end cuts, which a reducer
    /// or finaliser carries (copy 2). A row finaliser reads whole frames where they lie
    /// (copy 5).
    pub input_copy_bytes: u64,
    /// The scanner's own counters, summed across scans, and each peak the largest.
    pub scanner: wcol_parquet::Counters,
    /// Scan memory reserved, each part's largest across scans.
    pub scan_memory: crate::tasks::scan::ScanMemory,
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
        self.read_copy_bytes += other.read_copy_bytes;
        self.input_copy_bytes += other.input_copy_bytes;
        self.scanner += other.scanner;
        self.scan_memory = self.scan_memory.larger(other.scan_memory);
    }
}

/// Streams one pool task may take in or send out: the most scans one reducer reads, and the
/// most reducers one scan feeds. Fixed buffer totals are split across the ports
/// ([`port_budget`](crate::transport::port_budget)), so widening a job does not grow a task's
/// memory.
pub const MAX_STREAM_INPUT_PORTS: usize = 128;
pub const MAX_STREAM_OUTPUT_PORTS: usize = 128;

/// Status bits [`StreamPoolSession::step`] returns (the Wasm host reads the same bits).
pub const STEP_PROGRESS: u32 = 1;
pub const STEP_RUNNABLE: u32 = 2;
pub const STEP_FINISHED: u32 = 4;
pub const STEP_FAILED: u32 = 8;
pub const STEP_SPILL_EXEC: u32 = 16;
pub const STEP_RESIDENT_READY: u32 = 32;

/// A set of output ports, a bit a port.
type Ports = u128;
const _: () = assert!(MAX_STREAM_OUTPUT_PORTS <= Ports::BITS as usize);

/// The first `n` ports.
fn first_ports(n: usize) -> Ports {
    match n {
        0 => 0,
        n => Ports::MAX >> (Ports::BITS as usize - n),
    }
}

/// What an input port holds. On Workers a port keeps the buffer it opened with, which the host
/// writes and commits; a native host moves edge buffers in and out of it instead
/// (`docs/native-host.md` §4).
enum Slot {
    /// No buffer: a native host took the last one, and gives the next it publishes.
    Empty,
    /// A buffer holding nothing for the task: the host writes it, or takes it.
    Free(Box<[u8]>),
    /// A buffer holding `len` bytes for the task, from `Origin`: [`Origin::Outside`] when the
    /// host wrote them ([`StreamPoolSession::input_commit`]), as Workers' transport and the
    /// FFI do; a native host says where the buffer it moves came from
    /// ([`StreamPoolSession::input_give`]).
    Full(Box<[u8]>, usize, Origin),
    /// The buffer is lent to the task's stream, which reads its frames in place and gives it
    /// back, `Free`, once it has read every whole frame in it.
    Lent,
}

struct InPort {
    slot: Slot,
    ended: bool,
    absent: bool,
    end_notified: bool,
}

impl InPort {
    fn new(cap: usize) -> Self {
        Self {
            slot: Slot::Free(vec![0; cap].into_boxed_slice()),
            ended: false,
            absent: false,
            end_notified: false,
        }
    }

    fn full(&self) -> bool {
        matches!(self.slot, Slot::Full(..))
    }

    /// A full slot's buffer, length and origin, to lend to the task's stream: the slot is
    /// `Lent` until the stream gives the buffer back.
    fn lend(&mut self) -> Option<(Box<[u8]>, usize, Origin)> {
        match std::mem::replace(&mut self.slot, Slot::Lent) {
            Slot::Full(buf, len, origin) => Some((buf, len, origin)),
            other => {
                self.slot = other;
                None
            }
        }
    }

    /// The task has consumed the slot's bytes: the host may write or take it again.
    fn release(&mut self) {
        if let Slot::Full(buf, ..) = std::mem::replace(&mut self.slot, Slot::Empty) {
            self.slot = Slot::Free(buf);
        }
    }
}

/// An output port: a buffer the task writes, then publishes for the host to read or take.
struct OutPort {
    /// `None` while a native host holds the port's buffer.
    buf: Option<Box<[u8]>>,
    /// Bytes the task has written into `buf`.
    len: usize,
    /// Published: the host reads or takes `buf[..len]`, and the task writes no more until the
    /// host releases it or gives the port another buffer.
    full: bool,
}

impl OutPort {
    fn new(cap: usize) -> Self {
        Self {
            buf: Some(vec![0; cap].into_boxed_slice()),
            len: 0,
            full: false,
        }
    }

    /// Where the task writes next; `None` while the port is published or holds no buffer.
    fn room(&mut self) -> Option<&mut [u8]> {
        match &mut self.buf {
            Some(buf) if !self.full => Some(&mut buf[self.len..]),
            _ => None,
        }
    }

    /// Bytes the port's buffer holds in all.
    fn cap(&self) -> usize {
        self.buf.as_ref().map_or(0, |buf| buf.len())
    }

    /// Publish what the task has written, if anything.
    fn publish(&mut self) {
        self.full |= self.len > 0;
    }
}

enum Driver {
    /// A hash reducer program run by the reducer: its partials leave on output port 0.
    Reduce(Box<ReduceTask>),
    /// A finaliser: its rows leave on output port 0.
    Finalise(Box<FinaliseTask>),
    /// The scan task (`docs/scan-task.md`).
    Scan(Box<Reading<ScanTask>>),
    /// The Parquet concat: the file's bytes leave on output port 0.
    PageCopy(Box<Reading<PageCopy>>),
    /// A join task: its build ports to their ends, then its probe ports. Native only, for now
    /// (`docs/hash-join-plan.md`, decision 4): the Wasm builds leave it out.
    #[cfg(feature = "native")]
    Join(Box<Joining>),
}

/// A join task, and whether it has finished.
#[cfg(feature = "native")]
struct Joining {
    task: JoinTask,
    finished: bool,
}

/// What writing a port did: moved bytes on, or found no room for them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wrote {
    Moved,
    Blocked,
}

/// A task that reads from the host and writes to its output ports, stepped by
/// [`StreamPoolSession::step_reading_ports`]: the scan task, or the page copy.
trait HostReader {
    fn step(&mut self) -> WcolResult<TaskAction>;
    /// Bytes for `port`, as many as `out` holds; none when what waits might not fit.
    fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written>;
    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()>;
}

impl HostReader for ScanTask {
    fn step(&mut self) -> WcolResult<TaskAction> {
        Ok(ScanTask::step(self)?)
    }

    fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written> {
        Ok(ScanTask::write(self, port, out)?)
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        Ok(ScanTask::answer_claim(self, ticket, &bytes)?)
    }
}

impl HostReader for PageCopy {
    fn step(&mut self) -> WcolResult<TaskAction> {
        Ok(PageCopy::step(self))
    }

    fn write(&mut self, _port: u32, out: &mut [u8]) -> WcolResult<Written> {
        Ok(Written::Bytes(PageCopy::write(self, out)))
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        Ok(PageCopy::complete_read(self, ticket, bytes)?)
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
    /// Each input and output port's buffer size: every buffer a native host gives a port is
    /// this size.
    #[cfg(feature = "native")]
    input_bytes: usize,
    #[cfg(feature = "native")]
    output_bytes: usize,
    driver: Driver,
    error: Option<WcolError>,
    /// Bytes copied from host read buffers into a scan's: [`PipelineStats`].
    read_copy_bytes: u64,
    /// Output ports with news the host has not been told ([`Self::changed_output`]).
    changed: Ports,
    /// Whether every port's end is told: once the task has finished.
    ends_told: bool,
}

/// A threaded native host moves a session between workers (`docs/native-host.md` decision 9),
/// so the session must stay `Send`.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<StreamPoolSession>();
};

impl StreamPoolSession {
    /// Open the scan `program` runs over `table`, which its bytes cannot name.
    #[cfg(feature = "native")]
    pub fn open_held_scan(
        program: &[u8],
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
        table: crate::tasks::scan::memory::HeldTable,
    ) -> WcolResult<Self> {
        let (_, mut body) = plan_operator(program)?;
        let program = decode_scan_program(&mut body)?;
        let task = ScanTask::open_held(&program, output_bytes as usize, table)?;
        Self::open_scan(task, 0, output_ports, input_bytes, output_bytes)
    }

    fn open_scan(
        task: ScanTask,
        input_ports: u32,
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
    ) -> WcolResult<Self> {
        if task.ports() > output_ports {
            return Err(WcolError::from(format!(
                "the scan writes {} ports but the pool has {output_ports} output ports",
                task.ports()
            )));
        }
        Self::open(
            input_ports,
            output_ports,
            input_bytes,
            output_bytes,
            Driver::Scan(Reading::new(task)),
        )
    }

    /// Open the task `program` runs, on a host whose spill runs take `parts`.
    pub fn open_graph(
        program: &[u8],
        input_ports: u32,
        output_ports: u32,
        input_bytes: u32,
        output_bytes: u32,
        budget_share: u32,
        parts: RunParts,
    ) -> WcolResult<Self> {
        Self::validate_counts(input_ports, output_ports)?;
        let (op, mut body) = plan_operator(program)?;
        if op == OP_HASH_REDUCER {
            if output_ports == 0 {
                return Err(WcolError::from("the reducer needs an output port"));
            }
            let reducer = ReduceTask::open(
                &mut body,
                input_ports,
                budget_share,
                output_bytes as usize,
                parts,
            )?;
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::Reduce(Box::new(reducer)),
            );
        }
        if op == OP_FINALISE {
            if output_ports == 0 {
                return Err(WcolError::from("a finaliser needs an output port"));
            }
            let finaliser = FinaliseTask::open(
                &decode_finalise_program(program)?,
                input_ports,
                budget_share,
                output_bytes as usize,
                parts,
            )?;
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::Finalise(Box::new(finaliser)),
            );
        }
        if op == OP_SCAN {
            let program = decode_scan_program(&mut body)?;
            let task = ScanTask::open(&program, output_bytes as usize)?;
            return Self::open_scan(task, input_ports, output_ports, input_bytes, output_bytes);
        }
        #[cfg(feature = "native")]
        if op == crate::program::stream_program::OP_JOIN {
            let program = decode_join_program(&mut body)?;
            if program.input_ports() != input_ports {
                return Err(WcolError::from(format!(
                    "the join reads {} ports but the pool has {input_ports} input ports",
                    program.input_ports()
                )));
            }
            let task = JoinTask::open(&program, output_bytes as usize)?;
            if task.ports() > output_ports {
                return Err(WcolError::from(format!(
                    "the join writes {} ports but the pool has {output_ports} output ports",
                    task.ports()
                )));
            }
            let joining = Joining {
                task,
                finished: false,
            };
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::Join(Box::new(joining)),
            );
        }
        if op == OP_PAGE_COMPACT {
            if output_ports == 0 {
                return Err(WcolError::from("a page copy needs an output port"));
            }
            let copy = PageCopy::open(&decode_page_copy(&mut body)?).map_err(WcolError::from)?;
            return Self::open(
                input_ports,
                output_ports,
                input_bytes,
                output_bytes,
                Driver::PageCopy(Reading::new(copy)),
            );
        }
        Err(WcolError::from(format!(
            "the stream pool runs no opcode {op}"
        )))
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
            inputs: (0..input_ports).map(|_| InPort::new(in_cap)).collect(),
            outputs: (0..output_ports).map(|_| OutPort::new(out_cap)).collect(),
            #[cfg(feature = "native")]
            input_bytes: in_cap,
            #[cfg(feature = "native")]
            output_bytes: out_cap,
            driver,
            error: None,
            read_copy_bytes: 0,
            changed: 0,
            ends_told: false,
        })
    }

    fn validate_counts(input_ports: u32, output_ports: u32) -> WcolResult<()> {
        if input_ports as usize > MAX_STREAM_INPUT_PORTS {
            return Err(WcolError::from(format!(
                "stream pool input port count exceeds {MAX_STREAM_INPUT_PORTS}"
            )));
        }
        if output_ports as usize > MAX_STREAM_OUTPUT_PORTS {
            return Err(WcolError::from(format!(
                "stream pool output port count exceeds {MAX_STREAM_OUTPUT_PORTS}"
            )));
        }
        if input_ports == 0 && output_ports == 0 {
            return Err(WcolError::from("stream pool needs at least one port"));
        }
        Ok(())
    }

    /// Bytes the task's streams copied from the input slots they read in place.
    fn input_copy_bytes(&self) -> u64 {
        match &self.driver {
            Driver::Reduce(task) => wcol_aggregate::input_carried(&task.reducer),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => wcol_aggregate::input_carried(&m.reduce.reducer),
                Input::Stream(s) => stream::carried(&s.stream),
                Input::Rows(r) => r.copied(),
            },
            Driver::Scan(_) | Driver::PageCopy(_) => 0,
            #[cfg(feature = "native")]
            Driver::Join(_) => 0,
        }
    }

    pub fn error(&self) -> Option<&WcolError> {
        self.error.as_ref()
    }

    /// Combiner and reducer counters this session observed: a scan's and a reducer's, empty for
    /// any other task's.
    pub fn pipeline_stats(&self) -> PipelineStats {
        let copied = PipelineStats {
            read_copy_bytes: self.read_copy_bytes,
            input_copy_bytes: self.input_copy_bytes(),
            ..PipelineStats::default()
        };
        match &self.driver {
            Driver::Scan(scan) => PipelineStats {
                combine: scan.task.combine_stats(),
                keying: scan.task.keying_stats(),
                scan: scan.task.timings(),
                scanner: scan.task.counters(),
                scan_memory: scan.task.memory(),
                ..copied
            },
            Driver::Reduce(task) => PipelineStats {
                reduce: task.reducer.stats(),
                reduce_wait_polls: task.wait_polls,
                reduce_wait_ns: task.wait_ns,
                reduce_input_ns: task.input_ns,
                reduce_output_ns: task.output_ns,
                ..copied
            },
            _ => copied,
        }
    }

    pub fn input_ptr(&mut self, port: u32) -> *mut u8 {
        match self.inputs.get_mut(port as usize).map(|p| &mut p.slot) {
            Some(Slot::Free(buf)) => buf.as_mut_ptr(),
            _ => std::ptr::null_mut(),
        }
    }

    /// The bytes the host may write at [`Self::input_ptr`]: the port's slot, or 0 while it is
    /// not free or has ended.
    pub fn input_free(&self, port: u32) -> u32 {
        match self.inputs.get(port as usize) {
            Some(InPort {
                slot: Slot::Free(buf),
                ended: false,
                ..
            }) => buf.len() as u32,
            _ => 0,
        }
    }

    pub fn input_commit(&mut self, port: u32, length: u32) -> WcolResult<()> {
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if p.ended {
            return Err(WcolError::from("input slot busy or closed"));
        }
        let Slot::Free(buf) = std::mem::replace(&mut p.slot, Slot::Empty) else {
            return Err(WcolError::from("input slot busy or closed"));
        };
        if length == 0 || length as usize > buf.len() {
            p.slot = Slot::Free(buf);
            return Err(WcolError::from("invalid input commit length"));
        }
        p.slot = Slot::Full(buf, length as usize, Origin::Outside);
        Ok(())
    }

    pub fn input_end(&mut self, port: u32) -> WcolResult<()> {
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if p.full() || p.ended {
            return Err(WcolError::from("input slot busy or closed"));
        }
        p.ended = true;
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
        if p.full() || p.ended {
            return Err(WcolError::from("input slot busy"));
        }
        p.absent = true;
        p.ended = true;
        Ok(())
    }

    pub fn output_len(&self, port: u32) -> u32 {
        self.outputs
            .get(port as usize)
            .map_or(0, |p| if p.full { p.len as u32 } else { 0 })
    }

    pub fn output_ptr(&self, port: u32) -> *const u8 {
        match self.output(port) {
            [] => std::ptr::null(),
            bytes => bytes.as_ptr(),
        }
    }

    /// What `port`'s full slot holds, until `output_release`: a native host's safe view of
    /// what `output_ptr` and `output_len` give the Wasm host.
    pub fn output(&self, port: u32) -> &[u8] {
        match self.outputs.get(port as usize) {
            Some(OutPort {
                buf: Some(buf),
                len,
                full: true,
            }) => &buf[..*len],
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
        p.full = false;
        p.len = 0;
        Ok(())
    }

    /// The next output port with news since the host last asked, each once: what the task
    /// published, every port once the task has finished, for its end, and, natively, a port the
    /// task would write that holds no buffer. A host moves only these ports: the others have
    /// nothing to move.
    pub fn changed_output(&mut self) -> Option<u32> {
        if !self.ends_told && self.is_finished() {
            self.ends_told = true;
            self.changed |= first_ports(self.outputs.len());
        }
        if self.changed == 0 {
            return None;
        }
        let port = self.changed.trailing_zeros();
        self.changed &= self.changed - 1;
        Some(port)
    }

    pub fn output_done(&self, port: u32) -> u32 {
        let Some(out) = self.outputs.get(port as usize) else {
            return 0;
        };
        if out.full {
            return 0;
        }
        u32::from(self.is_finished())
    }

    /// Take `port`'s published buffer and the bytes it holds: the producer's end of moving an
    /// edge's buffer (`docs/native-host.md` §4). The port holds no buffer, and its task writes
    /// nothing, until [`Self::output_give`] gives it a free one. `None` while nothing is
    /// published.
    #[cfg(feature = "native")]
    pub fn output_take(&mut self, port: u32) -> Option<(Box<[u8]>, usize)> {
        let out = self.outputs.get_mut(port as usize).filter(|out| out.full)?;
        let len = std::mem::take(&mut out.len);
        out.full = false;
        out.buf.take().map(|buf| (buf, len))
    }

    /// Give `port`, which holds no buffer, a free one of the port's size.
    #[cfg(feature = "native")]
    pub fn output_give(&mut self, port: u32, buf: Box<[u8]>) -> WcolResult<()> {
        let size = self.output_bytes;
        let out = self
            .outputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid output port"))?;
        if out.buf.is_some() {
            return Err(WcolError::from("output port already holds a buffer"));
        }
        if buf.len() != size {
            return Err(WcolError::from(format!(
                "a {}-byte buffer for a {size}-byte output port",
                buf.len()
            )));
        }
        out.buf = Some(buf);
        Ok(())
    }

    /// Give `port`, which holds no buffer and has not ended, a published buffer of the port's
    /// size and the `len` bytes it holds, from `origin`: the consumer's end of moving an edge's
    /// buffer. [`Origin::Process`] only for a buffer a task of this process wrote.
    #[cfg(feature = "native")]
    pub fn input_give(
        &mut self,
        port: u32,
        buf: Box<[u8]>,
        len: usize,
        origin: Origin,
    ) -> WcolResult<()> {
        let size = self.input_bytes;
        let p = self
            .inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))?;
        if !matches!(p.slot, Slot::Empty) || p.ended {
            return Err(WcolError::from("input port holds a buffer or has ended"));
        }
        if buf.len() != size || len == 0 || len > size {
            return Err(WcolError::from(format!(
                "{len} bytes in a {}-byte buffer for a {size}-byte input port",
                buf.len()
            )));
        }
        p.slot = Slot::Full(buf, len, origin);
        Ok(())
    }

    /// Take `port`'s buffer once its task has consumed it. The port holds no buffer until
    /// [`Self::input_give`] gives it the next. `None` while the task still reads it, or the
    /// port holds none.
    #[cfg(feature = "native")]
    pub fn input_take(&mut self, port: u32) -> Option<Box<[u8]>> {
        let p = self.inputs.get_mut(port as usize)?;
        match std::mem::replace(&mut p.slot, Slot::Empty) {
            Slot::Free(buf) => Some(buf),
            slot => {
                p.slot = slot;
                None
            }
        }
    }

    pub fn step(&mut self, max_work: u32) -> u32 {
        if self.error.is_some() {
            return STEP_FAILED;
        }
        // The ports the step wrote, or would have: a reducer's and a finaliser's, port 0.
        let mut touched: Ports = match self.driver {
            Driver::Reduce(_) | Driver::Finalise(_) => 1,
            Driver::Scan(_) | Driver::PageCopy(_) => 0,
            #[cfg(feature = "native")]
            Driver::Join(_) => 0,
        };
        let (processed, spill_exec) = match &mut self.driver {
            Driver::Reduce(task) => Self::step_reduce_ports(
                &mut self.inputs,
                &mut self.outputs,
                &mut self.error,
                task,
                max_work as usize,
            ),
            Driver::Finalise(f) => Self::step_finalise_ports(
                &mut self.inputs,
                &mut self.outputs,
                &mut self.error,
                f,
                max_work as usize,
            ),
            Driver::Scan(scan) => (
                Self::step_reading_ports(
                    &mut self.outputs,
                    &mut self.error,
                    scan,
                    max_work,
                    &mut touched,
                ),
                scan.task.growth().is_some(),
            ),
            Driver::PageCopy(copy) => (
                Self::step_reading_ports(
                    &mut self.outputs,
                    &mut self.error,
                    copy,
                    max_work,
                    &mut touched,
                ),
                false,
            ),
            #[cfg(feature = "native")]
            Driver::Join(join) => (
                Self::step_join_ports(
                    &mut self.inputs,
                    &mut self.outputs,
                    &mut self.error,
                    join,
                    max_work,
                    &mut touched,
                ),
                join.task.growth().is_some(),
            ),
        };
        // A finished scan's resident k-means runs the command its host queued, then parks.
        #[cfg(feature = "kmeans")]
        let (processed, parked) = (processed + self.step_resident(), self.resident_ready());
        #[cfg(not(feature = "kmeans"))]
        let parked = false;
        self.publish(touched);
        let mut status = 0;
        if spill_exec {
            status |= STEP_SPILL_EXEC;
        }
        if processed > 0 {
            status |= STEP_PROGRESS;
        }
        if self.error.is_some() {
            status |= STEP_FAILED;
        } else if parked {
            status |= STEP_RESIDENT_READY;
        } else if self.is_finished() {
            status |= STEP_FINISHED;
        } else {
            status |= STEP_RUNNABLE;
        }
        status
    }

    /// Publish what a step wrote on the `touched` ports, and note each with news for the host:
    /// bytes to read or take, or, natively, no buffer to write into.
    fn publish(&mut self, mut touched: Ports) {
        while touched != 0 {
            let port = touched.trailing_zeros() as usize;
            touched &= touched - 1;
            let Some(out) = self.outputs.get_mut(port) else {
                continue;
            };
            out.publish();
            if out.full || out.buf.is_none() {
                self.changed |= 1 << port;
            }
        }
    }

    fn is_finished(&self) -> bool {
        match &self.driver {
            // The reducer finishes only once its last output is in the slot.
            Driver::Reduce(task) => task.finished,
            Driver::Finalise(f) => f.finished(),
            Driver::Scan(scan) => scan.finished,
            Driver::PageCopy(copy) => copy.finished,
            #[cfg(feature = "native")]
            Driver::Join(join) => join.finished,
        }
    }

    fn step_reduce_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        task: &mut ReduceTask,
        max_work: usize,
    ) -> (u32, bool) {
        let out = &mut outputs[0];
        let to_port = |frame: &mut OutputFrame| {
            let written = out.len;
            let Some(room) = out.room() else {
                return Ok(false);
            };
            // Each output is one frame, at most the slot (`Config::frame_bytes`), encoded
            // straight into it: one that does not fit what is left starts the next slot, so
            // every slot holds whole frames.
            let Some(to) = room.get_mut(..frame.bytes()) else {
                if written == 0 {
                    return Err(WcolError::from(
                        "a reducer frame larger than its output slot",
                    ));
                }
                out.full = true;
                return Ok(false);
            };
            frame.write(to);
            out.len += frame.bytes();
            out.full = out.len == out.cap();
            Ok(true)
        };
        // The reducer waits on the host, so the frames it has written go when the step ends.
        Self::step_reduce(inputs, error, task, max_work, to_port)
    }

    /// Step `task` until it waits, spills or has done `max_work`, each output frame to `output`:
    /// whether it took the frame, or had no room for it yet. Returns the work done and whether a
    /// spill operation waits on the host.
    fn step_reduce(
        inputs: &mut [InPort],
        error: &mut Option<WcolError>,
        task: &mut ReduceTask,
        max_work: usize,
        mut output: impl FnMut(&mut OutputFrame) -> WcolResult<bool>,
    ) -> (u32, bool) {
        use wcol_aggregate::{step, Action, Event};
        let mut work = 0;
        while work < max_work && !task.finished && task.spill.op_code() == 0 {
            let event = std::mem::replace(&mut task.next, Event::Poll);
            let done = |moved: &mut usize, n: usize, len: usize, op| {
                *moved += n;
                (*moved == len).then(|| {
                    *moved = 0;
                    Event::Done(op)
                })
            };
            let result = match step(&mut task.reducer, event) {
                Action::NeedInput => {
                    let started = tick();
                    Self::next_reduce_input(inputs, &mut task.reducer).map(|event| match event {
                        Some(event) => {
                            task.input_ns += since(started);
                            task.next = event;
                            true
                        }
                        None => {
                            task.wait_polls += 1;
                            task.wait_ns += since(started);
                            false
                        }
                    })
                }
                Action::Output { op, mut frame } => {
                    let started = tick();
                    let took = output(&mut frame);
                    task.output_ns += since(started);
                    took.inspect(|&took| {
                        if took {
                            task.next = Event::Done(op);
                        }
                    })
                }
                Action::Write { op, run, bytes } => {
                    task.waiting = Some(op);
                    task.spill.write(run, &bytes[task.moved..]).map(|n| {
                        if let Some(event) = done(&mut task.moved, n, bytes.len(), op) {
                            task.next = event;
                        }
                        true
                    })
                }
                Action::Seal { op, run } => {
                    task.waiting = Some(op);
                    task.spill.seal(run).map(|()| true)
                }
                Action::Read {
                    op,
                    run,
                    offset,
                    until,
                    buf,
                } => {
                    task.waiting = Some(op);
                    task.spill
                        .read(run, offset, buf.len(), until)
                        .map(|()| true)
                }
                Action::Grow {
                    op,
                    extra_bytes,
                    temporary_bytes,
                } => {
                    task.waiting = Some(op);
                    task.spill.grow(GrowPlan {
                        extra_bytes: extra_bytes as u64,
                        temporary_bytes: temporary_bytes as u64,
                        or_spill_rows: false,
                    });
                    Ok(true)
                }
                Action::Finished => {
                    task.finished = true;
                    Ok(true)
                }
                Action::Failed(e) => Err(crate::tasks::reduce::failure(e)),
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
        (work as u32, task.spill.op_code() != 0)
    }

    /// A finaliser sends its queued rows to port 0 before it reads on, so it holds at most one
    /// batch of rows: a merge's whole output, or a stream's one frame. A merge reads by
    /// stepping its reducer, spill included; a stream, a frame at a time.
    fn step_finalise_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        f: &mut FinaliseTask,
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
                    // Room for the groups its values hold comes first: the reducer's frame
                    // waits until it is granted.
                    Input::Merge(m) if m.growth().is_some() => {
                        spill = true;
                        break;
                    }
                    Input::Merge(m) if !m.reduce.finished => {
                        // The finaliser reads each frame's groups where the reducer staged them,
                        // and refuses a frame while the tail's rows wait for room in port 0, or
                        // while its values wait for room for the groups they hold.
                        let (values, room, tail) = (&mut m.values, &mut m.room, &mut f.tail);
                        let keep = |frame: &mut OutputFrame| match frame.groups() {
                            Some(groups) => {
                                crate::tasks::finalise::Merge::offer(values, room, tail, groups)
                                    .map_err(WcolError::from)
                            }
                            None => Ok(true),
                        };
                        let (n, waits) =
                            Self::step_reduce(inputs, error, &mut m.reduce, max_work - work, keep);
                        work += n as usize;
                        // A frame refused for room waits on the host as a spill op does.
                        spill = waits || m.growth().is_some();
                        if spill || n == 0 {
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
                    // Its held rows' room comes first, or their spill: nothing is read until
                    // the host has answered.
                    Input::Rows(r) if r.growth().is_some() || r.spilling().is_some() => {
                        spill = true;
                        break;
                    }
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
        // The rows written so far go when the step ends.
        (work as u32, spill)
    }

    /// Write the tail's queued bytes into port 0's slot: whether the tail moved on, bytes
    /// going or rows that print none, past a row cap, leaving.
    fn write_tail(out: &mut OutPort, sink: &mut RowSink) -> Result<bool, FinaliseError> {
        let written = out.len;
        let Some(room) = out.room() else {
            return Ok(false);
        };
        if room.is_empty() {
            out.full = true;
            return Ok(false);
        }
        let n = sink.write(0, room).map_err(FinaliseError::tail)?;
        if n == 0 && sink.pending_port().is_none() {
            return Ok(true);
        }
        // A frame that does not fit what is left goes in the next slot.
        if n == 0 && written == 0 {
            return Err(FinaliseError::tail("a row frame larger than its slot"));
        }
        out.len += n;
        out.full = n == 0 || out.len == out.cap();
        Ok(n > 0)
    }

    /// A streaming finaliser's one port's bytes lent to its stream, or its end: whether there
    /// were any, or the stream gave back the buffer it was lent, which it does first, since it
    /// needs bytes. A host may wait after a step without progress, so a freed slot is progress.
    fn feed_stream(inputs: &mut [InPort], stream: &mut StreamState) -> Result<bool, FinaliseError> {
        let failed = FinaliseError::Stream;
        let input = &mut inputs[0];
        let mut reclaimed = false;
        if matches!(input.slot, Slot::Lent) {
            if let Some(buf) = stream::reclaim(stream) {
                input.slot = Slot::Free(buf);
                reclaimed = true;
            }
        }
        if let Some((buf, len, origin)) = input.lend() {
            return stream::lend(stream, buf, len, origin)
                .map(|()| true)
                .map_err(failed);
        }
        if input.ended && !input.end_notified {
            input.end_notified = true;
            match input.absent {
                true => stream::absent(stream).map_err(failed)?,
                false => stream::end(stream),
            }
            return Ok(true);
        }
        Ok(reclaimed)
    }

    /// A row finaliser's next port's bytes decoded into `tail`, or its end, then `tail`'s:
    /// whether there was any. Its rows go to port 0 before the next, so it holds a slot's rows
    /// at most, unless a sort holds them, and those it spills are written before any more. `ended`
    /// once every port has, and `tail`.
    fn feed_rows(
        inputs: &mut [InPort],
        rows: &mut Rows,
        tail: &mut Tail,
        ended: &mut bool,
    ) -> Result<bool, FinaliseError> {
        if rows.write_spill()? {
            return Ok(true);
        }
        if let Some(port) = inputs.iter().position(InPort::full) {
            if let Slot::Full(buf, len, _) = &inputs[port].slot {
                rows.feed(port, &buf[..*len], tail)?;
            }
            inputs[port].release();
            return Ok(true);
        }
        let Some(port) = inputs
            .iter()
            .position(|input| input.ended && !input.end_notified)
        else {
            if rows.ports_ended() {
                *ended = rows.finish(tail)?;
                return Ok(true);
            }
            return Ok(false);
        };
        inputs[port].end_notified = true;
        rows.end(port)?;
        Ok(true)
    }

    /// The reducer asks only once every open stream waits, so any port's bytes, lent, or end
    /// will do; and each stream has read every whole frame in the buffer it was lent, so it
    /// gives it back. An absent port is a producer that never opened its stream: it sent this
    /// reducer nothing. `None` when every port is waiting on the host and none was given back:
    /// a host may wait after a step without progress, so a freed slot is progress, a `Poll`.
    fn next_reduce_input(
        inputs: &mut [InPort],
        reducer: &mut wcol_aggregate::Reducer,
    ) -> WcolResult<Option<wcol_aggregate::Event>> {
        use wcol_aggregate::{input_lend, input_reclaim, Event};
        let failed = |err| WcolError::from(format!("reducer input: {err:?}"));
        let mut reclaimed = false;
        for (port, input) in inputs.iter_mut().enumerate() {
            if matches!(input.slot, Slot::Lent) {
                if let Some(buf) = input_reclaim(reducer, port) {
                    input.slot = Slot::Free(buf);
                    reclaimed = true;
                }
            }
            if let Some((buf, len, origin)) = input.lend() {
                input_lend(reducer, port, buf, len, origin).map_err(failed)?;
                return Ok(Some(Event::Poll));
            }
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
        Ok(reclaimed.then_some(Event::Poll))
    }

    /// Step the scan task until it waits on the host: for a read it offers, one in flight, or
    /// room in a port's slot. Its frames are packed into each port's slot while they fit, and
    /// the ports it wrote are published when the step ends ([`Self::publish`]).
    fn step_reading_ports<T: HostReader>(
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        reading: &mut Reading<T>,
        max_work: u32,
        touched: &mut Ports,
    ) -> u32 {
        let mut work = 0;
        // An offered read stays offered until the host takes it (`take_read_at`).
        while work < max_work && !reading.finished && reading.read_at == (0, 0, 0, 0) {
            let action = match reading.task.step() {
                Ok(action) => action,
                Err(err) => {
                    *error = Some(err);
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
                    let task = &mut reading.task;
                    match Self::write_port(outputs, touched, port, |out| task.write(port, out)) {
                        Ok(Wrote::Moved) => work += 1,
                        Ok(Wrote::Blocked) => break,
                        Err(err) => {
                            *error = Some(err);
                            break;
                        }
                    }
                }
                TaskAction::Progress => work += 1,
                // A growth is the step's spill op (`step`).
                TaskAction::Wait | TaskAction::Grow => break,
                TaskAction::Finished => reading.finished = true,
            }
        }
        work
    }

    /// Write what the task's `write` puts in `port`'s slot: frames packed while they fit, and
    /// a frame that may not fit what is left in the next slot, as the reducer's are.
    fn write_port(
        outputs: &mut [OutPort],
        touched: &mut Ports,
        port: u32,
        write: impl FnOnce(&mut [u8]) -> WcolResult<Written>,
    ) -> WcolResult<Wrote> {
        let Some(out) = outputs.get_mut(port as usize) else {
            return Err(WcolError::from(format!(
                "the task writes port {port}, which the pool lacks"
            )));
        };
        *touched |= 1 << port;
        let written = out.len;
        let Some(room) = out.room().filter(|room| !room.is_empty()) else {
            return Ok(Wrote::Blocked);
        };
        match write(room)? {
            Written::Bytes(0) if written > 0 => {
                out.full = true;
                Ok(Wrote::Blocked)
            }
            Written::Bytes(0) => Err(WcolError::from("the task wrote nothing to an empty slot")),
            Written::Bytes(n) => {
                out.len += n;
                Ok(Wrote::Moved)
            }
            // The slot keeps the frame open in it, after what it holds, so it is not published
            // until the frame closes.
            Written::Held => {
                *touched &= !(1 << port);
                Ok(Wrote::Moved)
            }
        }
    }

    #[cfg(feature = "native")]
    /// Step the join task until it waits on the host: for input none of the ports it reads
    /// has, room in a port's slot, or a growth. It reads only its build ports until they have
    /// all ended: its probe ports' slots stay full, which holds the probe producers back.
    fn step_join_ports(
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        join: &mut Joining,
        max_work: u32,
        touched: &mut Ports,
    ) -> u32 {
        let mut work = 0;
        while work < max_work && !join.finished && error.is_none() {
            let moved = match join.task.step() {
                Ok(JoinAction::Write { port }) => {
                    let task = &mut join.task;
                    Self::write_port(outputs, touched, port, |out| task.write(port, out))
                        .map(|wrote| wrote == Wrote::Moved)
                }
                Ok(JoinAction::Input) => Self::feed_join(inputs, &mut join.task),
                Ok(JoinAction::Progress) => Ok(true),
                Ok(JoinAction::Grow) => Ok(false),
                Ok(JoinAction::Finished) => {
                    join.finished = true;
                    Ok(true)
                }
                Err(err) => Err(err),
            };
            match moved {
                Ok(true) => work += 1,
                Ok(false) => break,
                Err(err) => *error = Some(err),
            }
        }
        work
    }

    #[cfg(feature = "native")]
    /// The next slot's bytes, or end, of a port the join task reads now: whether there was
    /// any.
    fn feed_join(inputs: &mut [InPort], task: &mut JoinTask) -> WcolResult<bool> {
        for port in task.input_ports() {
            let input = &mut inputs[port];
            if let Slot::Full(buf, len, _) = &input.slot {
                task.feed(port, &buf[..*len])?;
                input.release();
                return Ok(true);
            }
            if input.ended && !input.end_notified {
                input.end_notified = true;
                task.end(port)?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn read_at(&self) -> (u32, u16, u64, u32) {
        match &self.driver {
            Driver::Scan(scan) => scan.read_at,
            Driver::PageCopy(copy) => copy.read_at,
            Driver::Reduce(_) | Driver::Finalise(_) => (0, 0, 0, 0),
            #[cfg(feature = "native")]
            Driver::Join(_) => (0, 0, 0, 0),
        }
    }

    /// Give read `ticket` the host's own buffer: a claim's answer, or a page copy's read, which
    /// keeps it. A scan's read lands in the scan's own buffer instead ([`Self::read_room`]).
    pub fn complete_read_at(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        // Completion is by ticket and leaves the exposed slot alone: it may already
        // hold a newer request, which the host claims with `take_read_at`.
        let reading: &mut dyn HostReader = match &mut self.driver {
            Driver::Scan(scan) if CLAIM_TICKETS.contains(&ticket) => &mut scan.task,
            Driver::Scan(_) => {
                return Err(WcolError::from(
                    "a scan's read lands in its own buffer: read_room or read_lend",
                ))
            }
            Driver::PageCopy(copy) => &mut copy.task,
            _ => return Err(WcolError::from("read_at on a session that reads nothing")),
        };
        reading
            .complete_read(ticket, bytes)
            .inspect_err(|err| self.error = Some(err.clone()))
    }

    /// Where the host writes read `ticket`'s `len` bytes on the session's own thread: the
    /// scan's own read buffer, so nothing is copied after the host's write (copy 1). The host
    /// says it wrote them with [`Self::read_landed`]; the room stays the read's until then.
    /// `None` for a claim or a page copy, which take the host's buffer with
    /// [`Self::complete_read_at`].
    pub fn read_room(&mut self, ticket: u32, len: usize) -> WcolResult<Option<&mut [u8]>> {
        let scan = match &mut self.driver {
            Driver::Scan(scan) if !CLAIM_TICKETS.contains(&ticket) => scan,
            Driver::Scan(_) | Driver::PageCopy(_) => return Ok(None),
            _ => return Err(WcolError::from("read_at on a session that reads nothing")),
        };
        let room = scan.task.read_room(ticket)?;
        room.get_mut(..len)
            .map(Some)
            .ok_or_else(|| WcolError::from("a read longer than the room its buffer has left"))
    }

    /// The host wrote `len` of read `ticket`'s bytes at the start of [`Self::read_room`],
    /// copying them from a buffer of its own (counted in `read_copy_bytes`).
    pub fn read_landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        let Driver::Scan(scan) = &mut self.driver else {
            return Err(WcolError::from(
                "a read landed in a session that is not a scan",
            ));
        };
        self.read_copy_bytes += len as u64;
        scan.task.read_landed(ticket, len).map_err(|err| {
            let err = WcolError::from(err);
            self.error = Some(err.clone());
            err
        })
    }

    /// Lend read `ticket`'s buffer, the scan's own: a native host reads the whole read into its
    /// start, on any thread, and gives it back with [`Self::read_give_back`], so nothing is
    /// copied after the read (copy 1). The session can step while the buffer is out, as edge
    /// buffers move (`docs/native-host.md` §5). `None` for a claim, or a page copy, which keeps
    /// the buffer the host reads into: the host gives either with [`Self::complete_read_at`].
    #[cfg(feature = "native")]
    pub fn read_lend(&mut self, ticket: u32) -> WcolResult<Option<Box<[u8]>>> {
        match &mut self.driver {
            Driver::Scan(scan) if !CLAIM_TICKETS.contains(&ticket) => scan
                .task
                .lend_read(ticket)
                .map(Some)
                .map_err(WcolError::from),
            Driver::Scan(_) | Driver::PageCopy(_) => Ok(None),
            _ => Err(WcolError::from("read_at on a session that reads nothing")),
        }
    }

    /// The host read `len` of read `ticket`'s bytes into the start of `buf`, which
    /// [`Self::read_lend`] lent.
    #[cfg(feature = "native")]
    pub fn read_give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        let Driver::Scan(scan) = &mut self.driver else {
            return Err(WcolError::from(
                "a read buffer back to a session that is not a scan",
            ));
        };
        scan.task.give_back_read(ticket, buf, len).map_err(|err| {
            let err = WcolError::from(err);
            self.error = Some(err.clone());
            err
        })
    }

    /// The host has taken the exposed ReadAt; clear the slot so stepping can expose the
    /// next one while earlier reads are still in flight (bounded by the plan's fetch depth).
    pub fn take_read_at(&mut self) {
        match &mut self.driver {
            Driver::Scan(scan) => scan.read_at = (0, 0, 0, 0),
            Driver::PageCopy(copy) => copy.read_at = (0, 0, 0, 0),
            Driver::Reduce(_) | Driver::Finalise(_) => {}
            #[cfg(feature = "native")]
            Driver::Join(_) => {}
        }
    }

    /// The reducer whose spill the host serves: a reducer's, or a merging finaliser's.
    fn reduce_task(&self) -> Option<&ReduceTask> {
        match &self.driver {
            Driver::Reduce(task) => Some(task),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => Some(&m.reduce),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Scan(_) | Driver::PageCopy(_) => None,
            #[cfg(feature = "native")]
            Driver::Join(_) => None,
        }
    }

    fn reduce_task_mut(&mut self) -> Option<&mut ReduceTask> {
        match &mut self.driver {
            Driver::Reduce(task) => Some(task),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) => Some(&mut m.reduce),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Scan(_) | Driver::PageCopy(_) => None,
            #[cfg(feature = "native")]
            Driver::Join(_) => None,
        }
    }

    /// The run operations the host serves: a reducer's, or a row finaliser's.
    fn runs(&self) -> Option<&Spill> {
        match self.row_task() {
            Some(rows) => rows.spilling().map(RowSpill::host),
            None => self.reduce_task().map(|task| &task.spill),
        }
    }

    fn row_task(&self) -> Option<&Rows> {
        match &self.driver {
            Driver::Finalise(f) => match &f.input {
                Input::Rows(rows) => Some(rows),
                Input::Merge(_) | Input::Stream(_) => None,
            },
            _ => None,
        }
    }

    fn row_task_mut(&mut self) -> Option<&mut Rows> {
        match &mut self.driver {
            Driver::Finalise(f) => match &mut f.input {
                Input::Rows(rows) => Some(rows),
                Input::Merge(_) | Input::Stream(_) => None,
            },
            _ => None,
        }
    }

    /// The growth a task that keeps rows waits on, encoded: a top-k's, a row finaliser's, or a
    /// merge's that sorts.
    fn growth(&self) -> Option<&[u8]> {
        match &self.driver {
            Driver::Scan(scan) => scan.task.growth(),
            Driver::Finalise(f) => match &f.input {
                Input::Rows(rows) => rows.growth(),
                Input::Merge(m) => m.growth(),
                Input::Stream(_) => None,
            },
            #[cfg(feature = "native")]
            Driver::Join(join) => join.task.growth(),
            Driver::Reduce(_) | Driver::PageCopy(_) => None,
        }
    }

    pub fn spill_op(&self) -> u8 {
        match self.growth() {
            Some(_) => crate::transport::spill::SPILL_OP_GROW,
            None => self.runs().map_or(0, Spill::op_code),
        }
    }

    pub fn spill_append_bytes(&self) -> &[u8] {
        match self.growth() {
            Some(plan) => plan,
            None => self.runs().map_or(&[], Spill::plan),
        }
    }

    /// The part the pending run put uploads: the task's part buffer, or, when the host takes parts
    /// of any size, the pending write where it lies in the reducer's or the rows' own block.
    pub fn spill_run_upload_body(&self) -> &[u8] {
        match self.row_task() {
            Some(rows) => rows.spilling().map_or(&[], RowSpill::upload),
            None => self
                .reduce_task()
                .map_or(&[], |task| task.spill.part(task.reducer.pending_write())),
        }
    }

    /// Where the host writes the pending run read. That is the rows' own block, or the reducer's
    /// merge block, which its pending read action names again when polled.
    pub fn spill_run_read_slot(&mut self, len: usize) -> WcolResult<*mut u8> {
        if let Some(rows) = self.row_task_mut() {
            let into = rows.read_into().filter(|into| into.len() == len);
            let none = "run read slot does not match a pending read";
            return Ok(into.ok_or_else(|| WcolError::from(none))?.as_mut_ptr());
        }
        let task = self
            .reduce_task_mut()
            .ok_or_else(|| WcolError::from("spill on a session that does not spill"))?;
        if task.spill.op_code() != crate::transport::spill::SPILL_OP_RUN_READ {
            return Err(WcolError::from("run read slot with no pending run read"));
        }
        match wcol_aggregate::step(&mut task.reducer, wcol_aggregate::Event::Poll) {
            wcol_aggregate::Action::Read { buf, .. } if buf.len() == len => Ok(buf.as_mut_ptr()),
            _ => Err(WcolError::from(
                "run read slot does not match the pending read",
            )),
        }
    }

    /// The host ran the waiting op: a reducer's spill op or growth, or those of a task that
    /// keeps rows.
    pub fn complete_spill(&mut self, ok: bool) -> WcolResult<()> {
        let no_spill = || WcolError::from("spill on a session that does not spill");
        match &mut self.driver {
            Driver::Reduce(task) => task.complete_spill(ok),
            Driver::Scan(scan) => scan.task.grown(ok).map_err(WcolError::from),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) if m.growth().is_some() => m.grown(ok).map_err(WcolError::from),
                Input::Merge(m) => m.reduce.complete_spill(ok),
                Input::Rows(rows) => rows.complete(ok, &mut f.tail),
                Input::Stream(_) => Err(no_spill()),
            },
            #[cfg(feature = "native")]
            Driver::Join(join) => join.task.grown(ok),
            Driver::PageCopy(_) => Err(no_spill()),
        }
    }
}

#[cfg(feature = "kmeans")]
mod resident;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::finalise::{FinaliseInput, FinaliseProgram};

    /// Every slot in these tests: a row frame of one value fits, two do not.
    const SLOT: u32 = 128;

    /// A session of a small real program, a row finaliser with no steps: the row frames that
    /// arrive on its input ports leave on output port 0, then the stream's end.
    fn passing_rows(input_ports: u32, output_ports: u32) -> WcolResult<StreamPoolSession> {
        let program = FinaliseProgram {
            producer_count: input_ports,
            input: FinaliseInput::Rows,
            catalog: Vec::new(),
            group_by: Vec::new(),
            aggregates: Vec::new(),
            computed: Vec::new(),
            steps: Vec::new(),
        };
        let task = FinaliseTask::open(&program, input_ports, 1, SLOT as usize, RunParts::Any)?;
        let driver = Driver::Finalise(Box::new(task));
        StreamPoolSession::open(input_ports, output_ports, SLOT, SLOT, driver)
    }

    /// A JSON tail whose cap falls on a batch's last row learns it has truncated only from the
    /// next batch's first row, which prints nothing: a write left with only that batch sends
    /// no bytes, and is no frame too large for its slot.
    #[cfg(feature = "coordinator")]
    #[test]
    fn a_tail_left_with_rows_past_its_cap_writes_nothing_and_goes_on() {
        let batch = |keys: Vec<i64>| {
            let mut batch = wcol_data::OwnedWcolBatch::empty();
            batch.push_i64_column(0, keys.clone(), vec![1; keys.len()]);
            batch.set_row_count(keys.len()).unwrap();
            batch
        };
        let column = crate::tasks::finalise::json::ResultColumn {
            name: "k".into(),
            column: 0,
            print: crate::tasks::finalise::json::Print::Plain,
        };
        let mut sink = RowSink::json(vec![column], 2);
        sink.push(batch(vec![1, 2])).unwrap();
        let mut out = OutPort::new(1024);
        while sink.pending_port().is_some() {
            let wrote = StreamPoolSession::write_tail(&mut out, &mut sink);
            assert!(matches!(wrote, Ok(true)));
        }
        let rows = std::str::from_utf8(&out.buf.as_ref().unwrap()[..out.len]).unwrap();
        assert!(rows.ends_with("[2]"), "{rows}");
        sink.push(batch(vec![3])).unwrap();
        let mut out = OutPort::new(1024);
        assert!(matches!(
            StreamPoolSession::write_tail(&mut out, &mut sink),
            Ok(true)
        ));
        assert_eq!((out.len, sink.pending_port()), (0, None));
        sink.end().unwrap();
        assert!(matches!(
            StreamPoolSession::write_tail(&mut out, &mut sink),
            Ok(true)
        ));
        let close = std::str::from_utf8(&out.buf.as_ref().unwrap()[..out.len]).unwrap();
        assert!(close.ends_with(",\"truncated\":true}"), "{close}");
    }

    /// A task that makes `writes` to port 0, then waits.
    struct Writes(Vec<Written>);

    impl HostReader for Writes {
        fn step(&mut self) -> WcolResult<TaskAction> {
            Ok(match self.0.is_empty() {
                true => TaskAction::Wait,
                false => TaskAction::Write { port: 0 },
            })
        }

        fn write(&mut self, _port: u32, _out: &mut [u8]) -> WcolResult<Written> {
            Ok(self.0.remove(0))
        }

        fn complete_read(&mut self, _ticket: u32, _bytes: Vec<u8>) -> WcolResult<()> {
            Err(String::from("no reads").into())
        }
    }

    /// A slot whose last write held rows in a frame left open in it goes nowhere, even with a
    /// frame before it, until the open frame closes.
    #[test]
    fn a_slot_holding_an_open_frame_is_not_published() {
        let mut outputs = [OutPort::new(64)];
        let (mut error, mut touched) = (None, 0);
        let mut reading = Reading::new(Writes(vec![Written::Bytes(10), Written::Held]));
        let work = StreamPoolSession::step_reading_ports(
            &mut outputs,
            &mut error,
            &mut reading,
            100,
            &mut touched,
        );
        assert_eq!((work, touched, outputs[0].len), (2, 0, 10), "held");
        reading.task.0.push(Written::Bytes(20));
        StreamPoolSession::step_reading_ports(
            &mut outputs,
            &mut error,
            &mut reading,
            100,
            &mut touched,
        );
        assert_eq!((touched, outputs[0].len), (1, 30), "closed, so published");
        assert!(error.is_none());
    }

    #[test]
    fn output_slot_pool_matches_logical_ports() {
        let one = passing_rows(1, 1).unwrap();
        assert_eq!(one.outputs.len(), 1);
        assert_eq!(one.outputs[0].cap(), SLOT as usize);
        let many = passing_rows(1, 128).unwrap();
        assert_eq!(many.outputs.len(), 128);
        assert!(many.outputs.iter().all(|port| port.cap() == SLOT as usize));
        assert!(passing_rows(1, 129).is_err());
        assert!(passing_rows(1, 0).unwrap().outputs.is_empty());
    }

    fn changed(s: &mut StreamPoolSession) -> Vec<u32> {
        std::iter::from_fn(|| s.changed_output()).collect()
    }

    /// A host moves only the ports with news: each port once it is published, and every port
    /// once the task has finished, for its end.
    #[test]
    fn a_host_is_told_only_the_ports_with_news() {
        let mut s = passing_rows(1, 4).unwrap();
        s.step(10);
        assert_eq!(changed(&mut s), [], "nothing written");
        // As a scan's step leaves its ports: two it would write, and bytes in one.
        s.outputs[2].len = 1;
        s.publish(0b0110);
        assert_eq!(changed(&mut s), [2]);
        assert_eq!(changed(&mut s), [], "told once");
        s.output_release(2).unwrap();
        s.input_end(0).unwrap();
        assert_ne!(s.step(10) & STEP_FINISHED, 0);
        assert_eq!(changed(&mut s), [0, 1, 2, 3], "every port's end");
        assert_eq!(s.output_done(0), 0, "its stream's last frame is unread");
        s.output_release(0).unwrap();
        assert!((0..4).all(|port| s.output_done(port) == 1));
        assert_eq!(changed(&mut s), [], "each end told once");
    }

    /// The calls a native host moves an edge's buffers with.
    #[cfg(feature = "native")]
    mod moved_buffers {
        use super::*;
        use crate::tasks::page_copy::program::{CopiedChunk, CopiedRowGroup, PageCopyProgram};
        use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress};

        /// The first `N` frames of a stream of rows, one value each: `0`, `1` and on.
        fn row_frames<const N: usize>() -> [Vec<u8>; N] {
            let mut egress = RowBatchWcsEgress::with_frame_bytes(SLOT as usize);
            std::array::from_fn(|value| {
                let mut batch = OwnedWcolBatch::empty();
                batch.push_i64_column(0, vec![value as i64], vec![1]);
                batch.set_row_count(1).unwrap();
                egress.push_batch(batch).unwrap();
                egress.drain_to_vec().unwrap()
            })
        }

        /// Write `bytes` into `port`'s free slot and commit them, as the Workers host does.
        fn commit(s: &mut StreamPoolSession, port: u32, bytes: &[u8]) {
            let Slot::Free(buf) = &mut s.inputs[port as usize].slot else {
                panic!("input port {port} is not free");
            };
            buf[..bytes.len()].copy_from_slice(bytes);
            s.input_commit(port, bytes.len() as u32).unwrap();
        }

        /// A native host gives a port a buffer only once its task would write there. The task
        /// is a page copy: it writes the file's magic, then waits for the read it asks for.
        #[test]
        fn a_port_without_a_buffer_has_news_once_its_task_would_write_there() {
            let page = [7; 60];
            let copy = PageCopy::open(&PageCopyProgram {
                inputs: 1,
                columns: vec![crate::testutil::catalog().swap_remove(0)],
                row_groups: vec![CopiedRowGroup {
                    input: 0,
                    rows: 4,
                    chunks: vec![CopiedChunk {
                        start: 4,
                        dictionary: 0,
                        compressed: page.len() as u64,
                        uncompressed: page.len() as u64,
                    }],
                }],
            });
            let driver = Driver::PageCopy(Reading::new(copy.unwrap()));
            let mut s = StreamPoolSession::open(0, 1, SLOT, SLOT, driver).unwrap();
            s.step(10);
            assert_eq!(changed(&mut s), [0]);
            let (buf, _) = s.output_take(0).unwrap();
            let (ticket, ..) = s.read_at();
            s.take_read_at();
            s.step(10);
            assert_eq!(changed(&mut s), [], "nothing to write");
            s.complete_read_at(ticket, page.to_vec()).unwrap();
            s.step(10);
            assert_eq!(changed(&mut s), [0], "its task waits for a buffer");
            s.output_give(0, buf).unwrap();
            s.step(1);
            assert_eq!(changed(&mut s), [0]);
            assert_eq!(s.output(0), page);
        }

        /// An edge's two buffers go round Free → Writing → Published → Reading → Free between
        /// two sessions through the four native calls, and are never in two places.
        #[test]
        fn edge_buffers_move_between_sessions_without_a_copy() {
            let mut producer = passing_rows(1, 1).unwrap();
            let mut consumer = passing_rows(1, 1).unwrap();
            // The consumer's own slot starts on the edge's free queue.
            let mut free = vec![consumer.input_take(0).unwrap()];
            assert!(
                consumer.input_take(0).is_none(),
                "the port holds no buffer now"
            );
            for pair in row_frames::<8>().chunks(2) {
                commit(&mut producer, 0, &pair[0]);
                producer.step(10);
                let (buf, len) = producer.output_take(0).unwrap();
                let at = buf.as_ptr();
                assert!(producer.output_take(0).is_none(), "taken once");
                // Nothing is written while the port holds no buffer: the task reads the next
                // frame, then waits.
                commit(&mut producer, 0, &pair[1]);
                producer.step(10);
                assert_eq!(producer.step(10) & STEP_PROGRESS, 0);
                producer.output_give(0, free.pop().unwrap()).unwrap();
                assert_ne!(producer.step(10) & STEP_PROGRESS, 0);
                assert_eq!(producer.output(0), pair[1]);
                producer.output_release(0).unwrap();

                let sent = buf[..len].to_vec();
                assert_eq!(sent, pair[0]);
                consumer.input_give(0, buf, len, Origin::Process).unwrap();
                assert!(consumer.input_take(0).is_none(), "unread");
                consumer.step(10);
                assert_ne!(consumer.output_len(0), 0);
                consumer.output_release(0).unwrap();
                let back = consumer.input_take(0).unwrap();
                assert_eq!(back.as_ptr(), at, "the same buffer, moved");
                free.push(back);
            }
        }

        #[test]
        fn the_native_calls_refuse_a_buffer_out_of_place() {
            let mut s = passing_rows(1, 1).unwrap();
            let slot = SLOT as usize;
            let buf = |n: usize| vec![0; n].into_boxed_slice();
            assert!(
                s.output_give(0, buf(slot)).is_err(),
                "the port holds its own"
            );
            assert!(
                s.input_give(0, buf(slot), 1, Origin::Process).is_err(),
                "the port holds its own"
            );
            let mut own = s.input_take(0).unwrap();
            assert!(
                s.input_give(0, buf(slot / 2), 1, Origin::Process).is_err(),
                "another size"
            );
            assert!(
                s.input_give(0, buf(slot), 0, Origin::Process).is_err(),
                "nothing published"
            );
            assert!(
                s.input_give(0, buf(slot), slot + 1, Origin::Process)
                    .is_err(),
                "more than it holds"
            );
            let [frame] = row_frames();
            own[..frame.len()].copy_from_slice(&frame);
            s.input_give(0, own, frame.len(), Origin::Process).unwrap();
            assert!(s.input_end(0).is_err(), "End waits behind the data");
            s.step(10);
            let (out, _) = s.output_take(0).unwrap();
            assert!(s.output_give(0, buf(slot * 2)).is_err(), "another size");
            s.output_give(0, out).unwrap();
            assert!(s.input_take(0).is_some());
            s.input_end(0).unwrap();
        }
    }
}
