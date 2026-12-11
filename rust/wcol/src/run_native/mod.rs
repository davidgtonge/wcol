//! `run_native`: every task of an execution graph in one process, through `StreamPoolSession`,
//! the entry Workers use. One runner with two executors (`docs/native-host.md` decision 2,
//! section 8): [`run_native`] on one thread, or on a pool of workers ([`Executor`]). Both run
//! each task with the same loop, over the same run states ([`run`]) and edges ([`edge`]); they
//! differ only in what synchronises the scheduling state, and in where I/O runs ([`Host`]).
//!
//! - **A task runs until blocked:** it applies its completions, moves its edges' buffers,
//!   steps, takes any offered read or spill op, and moves buffers again, while any of that made
//!   progress (Workers' idle rule, `runAdvance` in `stream-pool.ts`).
//! - **A run that cannot go on fails:** when no task is runnable or running and no I/O is
//!   outstanding, but tasks are unfinished, it is [`NativeError::Stalled`], with what each
//!   task waits on.
//! - **Edges move buffers; the host copies no frame byte** (native-host.md §4). Each task owns
//!   its edges' ends, and moves only those, so nothing guards a session while it steps.
//! - **Reads** are byte ranges of a [`Source`], a file read in place (`pread`), landing in the
//!   scan's own buffer, lent out and given back as edge buffers are (copy 1 stays gone off the
//!   worker's thread); claims are answered inline from [`claims`]; spill runs go to a file per
//!   task, in a directory per run ([`spill`]).
//! - **A task's memory goes when it ends:** its session, edge ends and spill file are dropped
//!   then, not when the graph ends, and only what it measured is kept ([`Ended`]).
//! - **Memory is a budget** ([`memory`]): every task's floor is reserved before any opens, and
//!   a reducer whose table fills asks the rest of the budget for more, spilling if refused.
//! - **Time** is measured where it goes: opening the sessions, each task's steps, and the
//!   host's buffer moves on edges (`native_bench`, native-host.md stage 0).

mod claims;
mod edge;
mod memory;
mod run;
mod single;
mod spill;
mod threads;
mod wiring;

use std::collections::VecDeque;
use std::fs::File;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::time::{Duration, Instant};

use crate::alloc_track;
use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::tasks::reduce::frame_bytes;
use wcol_exec::tasks::{finalise, reduce, scan};
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::{
    decode_grow, decode_run_put_open, decode_run_read_open, GrowPlan, RunParts, SPILL_OP_GROW,
    SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};
use wcol_exec::transport::stream_pool::{
    PipelineStats, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_plan::plan::execution_graph::{ExecutionPlan, ExecutionTask, TaskProgram};

use claims::Claims;
use edge::{In, Out};
pub use memory::Memory;
use memory::{Floor, Pool};
pub use run::{BadTransition, Run};
pub use single::Order;
use spill::{Spill, SpillDir};
pub use threads::Threads;
use wiring::{wire, TaskPorts, Wiring};

/// Workers' work per step.
const STEP_WORK: u32 = 100;
/// Tasks sharing a group target: each task opens with its own.
const BUDGET_SHARE: u32 = 1;
/// A run is an extent of its task's file ([`spill`]), which takes parts of any size: each part is
/// written from the reducer's own block, with no part buffer in its floor.
const RUN_PARTS: RunParts = RunParts::Any;
/// What the host holds for a task besides its program, at most: its slot, run state,
/// completion and claim queues, spill directory and share of the I/O submission queue. About
/// 1 KiB measured.
const TASK_HOST_BYTES: u64 = 2 << 10;
/// What an edge's two bounded channels and their ends take, at most. About 1.5 KiB measured.
const EDGE_HOST_BYTES: u64 = 2 << 10;
/// What a task's session holds itself besides what its kind counts, at most: its decoded
/// program's header, its pool's state, its counters. About 4 KiB measured.
const SESSION_BYTES: usize = 8 << 10;
/// What a session holds for each of its ports besides the port's slot, at most. About 32
/// bytes measured.
const PORT_BYTES: usize = 64;

/// The writer a task with no outgoing edge wrote its output to, as it came.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkOutput<W> {
    pub task: u32,
    pub out: W,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeRun<W> {
    /// In plan order.
    pub sinks: Vec<SinkOutput<W>>,
    /// Bytes the tasks put in spill runs.
    pub spilled_bytes: u64,
    /// Time opening every task's session, summed across the threads that opened them: programs
    /// decoded, slots and tables allocated.
    pub open_time: Duration,
    /// Time in each task's steps, in plan order.
    pub step_time: Vec<Duration>,
    /// Time the host spent moving buffers on edges, summed across threads.
    pub edge_time: Duration,
    /// Buffers the edges carried from producer to consumer.
    pub edge_moves: u64,
    /// Time workers waited with no task to run, summed across workers: zero on one thread.
    pub idle_time: Duration,
    /// Time threads waited for the scheduler's lock, summed: zero on one thread.
    pub lock_wait: Duration,
    /// Combiner and reducer traffic, summed across this graph's tasks.
    pub pipeline: PipelineStats,
    /// Heap each session added at open, on the thread that opened it, in plan order: the
    /// tables and slots that dominate a task's memory. Zero unless the counting allocator
    /// counts ([`alloc_track`]).
    pub task_open_bytes: Vec<u64>,
    /// The most heap each task's session held, counted around its own calls (its open, steps
    /// and completions) on whichever thread made them, in plan order. Zero unless the counting
    /// allocator counts; edge buffers changing hands between tasks are the host's moves, not
    /// counted.
    pub task_heap_bytes: Vec<u64>,
    /// The most each task held of the budget, in plan order: its floor, its grants, and the
    /// most temporary bytes at once. A counted run fails if a task's heap passed it
    /// ([`NativeError::OverHeld`]).
    pub task_held_bytes: Vec<u64>,
    /// Combiner and reducer traffic of each task, in plan order.
    pub task_pipeline: Vec<PipelineStats>,
    /// The budget, the floors reserved from it, and the growths granted from the rest.
    pub memory: Memory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeError {
    /// Not a graph, or one whose edges the ports cannot carry.
    Graph(String),
    Open {
        task: u32,
        error: String,
    },
    /// A task failed, or its host answered it wrongly.
    Task {
        task: u32,
        error: String,
    },
    /// Tasks are unfinished, but none is runnable and no I/O is outstanding.
    Stalled {
        waiting: Vec<(u32, Wait)>,
    },
    Scheduler(BadTransition),
    /// The tasks' floors and the host's own structures, summed, exceed the host's budget:
    /// nothing opened.
    OverBudget {
        floors: u64,
        budget: u64,
    },
    /// Counted, a task's heap passed what it held of the budget, its floor and grants: memory
    /// the budget did not count.
    OverHeld {
        task: u32,
        heap: u64,
        held: u64,
    },
}

/// What an unfinished task waits on when a run stalls. No I/O is outstanding then, so it is
/// an edge, or nothing the graph can give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// An output it filled, which no consumer takes, or a free buffer no consumer gives back.
    Output,
    /// An input edge that has not ended.
    Input,
    /// Neither: its program waits on something the graph does not give it.
    Nothing,
}

impl core::fmt::Display for NativeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Graph(why) => write!(f, "graph: {why}"),
            Self::Open { task, error } => write!(f, "task {task} did not open: {error}"),
            Self::Task { task, error } => write!(f, "task {task}: {error}"),
            Self::Stalled { waiting } => write!(f, "stalled: (task, wait) {waiting:?}"),
            Self::Scheduler(bad) => write!(f, "scheduler: {bad:?}"),
            Self::OverBudget { floors, budget } => write!(
                f,
                "the tasks' floors and the host's structures are {floors} bytes, over the host's budget of {budget}"
            ),
            Self::OverHeld { task, heap, held } => write!(
                f,
                "task {task}'s heap reached {heap} bytes, past the {held} its floor and grants hold"
            ),
        }
    }
}

impl From<BadTransition> for NativeError {
    fn from(bad: BadTransition) -> Self {
        Self::Scheduler(bad)
    }
}

/// Which executor runs a graph (decision 2): this thread, in an order, or a pool of workers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Executor {
    Single(Order),
    Threads(Threads),
}

impl From<Order> for Executor {
    fn from(order: Order) -> Self {
        Self::Single(order)
    }
}

impl From<Threads> for Executor {
    fn from(threads: Threads) -> Self {
        Self::Threads(threads)
    }
}

/// Where a source's reads come from. Each read is a byte range, read into the scan's own
/// buffer, so no source is ever held whole.
#[derive(Clone, Copy, Debug)]
pub enum Source<'a> {
    /// A file, read in place by any thread (`pread`).
    File(&'a File),
    /// Bytes already in memory: a test fake for fixtures. Production callers read files.
    Memory(&'a [u8]),
}

impl Source<'_> {
    /// Fill `buf` with the source's bytes from `offset`.
    fn read_exact_at(self, buf: &mut [u8], offset: u64) -> Result<(), String> {
        let len = buf.len();
        let out_of_range = || format!("read at {offset}+{len} is out of range");
        match self {
            Source::File(file) => file.read_exact_at(buf, offset).map_err(|err| {
                if err.kind() == ErrorKind::UnexpectedEof {
                    out_of_range()
                } else {
                    format!("read at {offset}+{len}: {err}")
                }
            }),
            Source::Memory(bytes) => {
                let bytes = usize::try_from(offset)
                    .ok()
                    .and_then(|start| bytes.get(start..start.checked_add(len)?))
                    .ok_or_else(out_of_range)?;
                buf.copy_from_slice(bytes);
                Ok(())
            }
        }
    }
}

/// Run `exec`'s graph on `executor` within `budget` bytes of engine memory. `sources[i]`
/// answers reads of source `i`, and each sink, a task with no outgoing edge, writes its output
/// to `sink(its task id)` as the output comes. A graph whose floors exceed `budget` opens
/// nothing ([`NativeError::OverBudget`]).
pub fn run_native<W: Write + Send>(
    exec: &ExecutionPlan,
    sources: &[Source<'_>],
    executor: impl Into<Executor>,
    budget: u64,
    sink: impl FnMut(u32) -> W,
) -> Result<NativeRun<W>, NativeError> {
    let spill_dir = SpillDir::new();
    let Prepared {
        tasks,
        claims,
        pool,
    } = prepare(exec, budget, &spill_dir, sink)?;
    let (tasks, waited, memory) = match executor.into() {
        Executor::Single(order) => {
            let (tasks, memory) = single::run(tasks, claims, pool, sources, order)?;
            (tasks, Waited::default(), memory)
        }
        Executor::Threads(threads) => threads::run(tasks, claims, pool, sources, threads)?,
    };
    let run = finish_run(tasks, waited, memory);
    spill_dir.remove().map_err(NativeError::Graph)?;
    run
}

/// Time threads waited: for a task to run, and for the scheduler's lock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Waited {
    idle: Duration,
    lock: Duration,
}

/// `exec`'s tasks' floors and the host's own structures, summed, if within `budget`: what the
/// host reserves before it opens any task (`docs/native-host.md` section 6). Each floor counts
/// its task's slots, so an edge, its producer's output slot and its consumer's input slot, is
/// not counted again.
pub fn check_budget(exec: &ExecutionPlan, budget: u64) -> Result<u64, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let (_, pool) = reserve(tasks, &wiring, budget)?;
    Ok(pool.memory().floors + pool.memory().host)
}

/// Each task's encoded program, and the pool left once the host's own structures and every
/// task's floor are reserved from `budget`.
fn reserve(
    tasks: &[ExecutionTask],
    wiring: &Wiring,
    budget: u64,
) -> Result<(Vec<Vec<u8>>, Pool), NativeError> {
    let programs: Vec<Vec<u8>> = tasks.iter().map(|task| task.program.encode()).collect();
    let host = host_bytes(&programs, wiring.wires.len());
    Ok((programs, Pool::new(budget, host, floors(tasks, wiring)?)?))
}

/// What the host holds itself (section 6): each task's encoded program and scheduling state,
/// and each edge's channels. Every buffer they carry is a task's, counted in its floor.
fn host_bytes(programs: &[Vec<u8>], edges: usize) -> u64 {
    let encoded: u64 = programs
        .iter()
        .map(|program| program.capacity() as u64)
        .sum();
    encoded + programs.len() as u64 * TASK_HOST_BYTES + edges as u64 * EDGE_HOST_BYTES
}

/// Each task's floor, in plan order, and the part of it in its output slots.
fn floors(tasks: &[ExecutionTask], wiring: &Wiring) -> Result<Vec<Floor>, NativeError> {
    let wired = wiring.tasks.iter().zip(&wiring.slots);
    tasks
        .iter()
        .zip(wired)
        .map(|(task, (ports, slots))| {
            let bytes = floor(&task.program, ports, *slots).map_err(|error| NativeError::Open {
                task: task.id,
                error,
            })?;
            Ok(Floor {
                bytes: bytes as u64,
                outputs: (ports.outputs as u64).saturating_mul(slots.output as u64),
            })
        })
        .collect()
}

/// A task's floor, its slots included, as its kind sums it: a reducer's opens its table small
/// and asks for each growth (section 6). Each also holds its session's own structures.
fn floor(program: &TaskProgram, ports: &TaskPorts, slots: Slots) -> Result<usize, String> {
    let session = (ports.inputs as usize + ports.outputs as usize) * PORT_BYTES + SESSION_BYTES;
    let kind = match program {
        TaskProgram::Scan(program) => {
            scan::task::task_bytes(program, slots, ports.outputs as usize)
                .map_err(|e| e.to_string())
        }
        TaskProgram::Reducer(program) => {
            reduce::config(program, BUDGET_SHARE, frame_bytes(slots.output))
                .map_err(|e| format!("{e:?}"))
                .and_then(|config| {
                    reduce::task_bytes(&config, slots, RUN_PARTS).map_err(|e| format!("{e:?}"))
                })
        }
        TaskProgram::Finaliser(program) => {
            finalise::task_bytes(program, BUDGET_SHARE, slots, RUN_PARTS)
                .map_err(|e| format!("{e:?}"))
        }
    }?;
    kind.checked_add(session)
        .ok_or_else(|| "the task's floor is larger than memory".into())
}

/// A graph's tasks, none open yet, with its scans' claim queues and the pool left once the
/// host's structures and every task's floor are reserved.
struct Prepared<W> {
    tasks: Vec<Slot<W>>,
    claims: Claims,
    pool: Pool,
}

/// Reserve the host's structures and every task's floor from `budget`, so a graph refused
/// opens nothing, then make each task of `exec`, its ports the size of its edges and a sink
/// with its writer, and give each edge's ends to its tasks. A task opens on the thread that
/// first runs it ([`Unopened::open`]).
fn prepare<W: Write>(
    exec: &ExecutionPlan,
    budget: u64,
    spill_dir: &SpillDir,
    mut sink: impl FnMut(u32) -> W,
) -> Result<Prepared<W>, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let (programs, pool) = reserve(tasks, &wiring, budget)?;
    let mut unopened: Vec<Unopened<W>> = tasks
        .iter()
        .zip(programs)
        .zip(wiring.tasks)
        .zip(wiring.slots)
        .map(|(((task, program), ports), slots)| Unopened {
            id: task.id,
            program,
            slots,
            outs: Vec::new(),
            ins: Vec::new(),
            spill: spill_dir.spill(task.id),
            sink: ports.sink.then(|| sink(task.id)),
            ports,
        })
        .collect();
    for wire in &wiring.wires {
        let (out, into) = edge::edge(wire.from, wire.output, wire.to, wire.input);
        unopened[wire.to].ins.push(into);
        unopened[wire.from].outs.push(out);
    }
    Ok(Prepared {
        tasks: unopened.into_iter().map(Slot::Unopened).collect(),
        claims: Claims::new(tasks),
        pool,
    })
}

/// What the run measured, from its tasks' ends in plan order, and each sink's writer: an error
/// if, counted, a task's heap passed what it held of the budget.
fn finish_run<W>(
    tasks: Vec<Ended<W>>,
    waited: Waited,
    memory: Memory,
) -> Result<NativeRun<W>, NativeError> {
    let mut run = NativeRun {
        sinks: Vec::new(),
        spilled_bytes: 0,
        open_time: Duration::ZERO,
        step_time: Vec::with_capacity(tasks.len()),
        edge_time: Duration::ZERO,
        edge_moves: 0,
        idle_time: waited.idle,
        lock_wait: waited.lock,
        pipeline: PipelineStats::default(),
        task_open_bytes: Vec::with_capacity(tasks.len()),
        task_heap_bytes: Vec::with_capacity(tasks.len()),
        task_held_bytes: Vec::with_capacity(tasks.len()),
        task_pipeline: Vec::with_capacity(tasks.len()),
        memory,
    };
    for task in tasks {
        let heap = task.measured.heap_peak;
        if heap > task.held {
            return Err(NativeError::OverHeld {
                task: task.id,
                heap,
                held: task.held,
            });
        }
        run.task_heap_bytes.push(heap);
        run.task_held_bytes.push(task.held);
        run.pipeline.absorb(task.pipeline);
        run.task_pipeline.push(task.pipeline);
        run.open_time += task.measured.open_time;
        run.step_time.push(task.measured.step_time);
        run.task_open_bytes.push(task.measured.open_bytes);
        run.edge_time += task.measured.edge_time;
        run.edge_moves += task.measured.edge_moves;
        run.spilled_bytes += task.spilled_bytes;
        if let Some(out) = task.sink {
            run.sinks.push(SinkOutput { task: task.id, out });
        }
    }
    Ok(run)
}

/// A task in an executor's table. The table is allocated once and its slots are replaced in
/// place, so a slot as large as its largest variant costs nothing per move, where boxing one
/// would allocate per task.
#[allow(clippy::large_enum_variant)]
enum Slot<W> {
    /// Not run yet: its session opens where it first runs.
    Unopened(Unopened<W>),
    /// Unfinished, and no thread runs it.
    Parked(Task<W>),
    /// A worker runs it.
    Running,
    Ended(Ended<W>),
}

/// Every task's end, in plan order: the run's end, when no task is left unfinished.
fn ended<W>(slots: Vec<Slot<W>>) -> Result<Vec<Ended<W>>, NativeError> {
    let unfinished = |from, to| NativeError::Scheduler(BadTransition { from, to });
    slots
        .into_iter()
        .map(|slot| match slot {
            Slot::Ended(ended) => Ok(ended),
            Slot::Unopened(_) => Err(unfinished(Run::Queued, "the run's end, never run")),
            Slot::Parked(_) => Err(unfinished(Run::Idle, "the run's end, unfinished")),
            Slot::Running => Err(unfinished(
                Run::Running,
                "the run's end, while a worker holds it",
            )),
        })
        .collect()
}

/// What a task measured, kept past its end.
#[derive(Clone, Copy, Debug, Default)]
struct Measured {
    open_time: Duration,
    step_time: Duration,
    edge_time: Duration,
    /// Buffers its input ports took.
    edge_moves: u64,
    /// Heap this session added when it opened.
    open_bytes: u64,
    /// What the session's own calls have allocated less what they freed, and the most that
    /// reached: counted only while the counting allocator counts.
    heap: isize,
    heap_peak: u64,
}

impl Measured {
    /// Make one of the session's own calls, counting what it allocates and frees, on this
    /// thread, as the task's heap. A run not counted reads no counter.
    fn heap<T>(&mut self, call: impl FnOnce() -> T) -> T {
        if !alloc_track::counting() {
            return call();
        }
        let mark = alloc_track::thread_mark();
        let out = call();
        let peak = self.heap + (alloc_track::thread_peak() - mark);
        self.heap += alloc_track::thread_bytes() - mark;
        self.heap_peak = self.heap_peak.max(peak.max(0) as u64);
        out
    }
}

/// A task that ended: what it measured, and a sink's writer, flushed. Its session, edge ends
/// and spill file went when it ended.
struct Ended<W> {
    id: u32,
    measured: Measured,
    /// The most it held of the budget, as the pool gives it once the task ended.
    held: u64,
    pipeline: PipelineStats,
    spilled_bytes: u64,
    sink: Option<W>,
}

/// One task: its session and edge ends, which only the thread running it touches, and what it
/// has measured.
struct Task<W> {
    id: u32,
    session: StreamPoolSession,
    ports: TaskPorts,
    outs: Vec<Out>,
    ins: Vec<In>,
    spill: Spill,
    /// Where a sink writes its output.
    sink: Option<W>,
    measured: Measured,
}

/// A read a task submitted, by source and byte range, and the task's own buffer it lands in,
/// lent until the read completes.
struct Read {
    ticket: u32,
    source: usize,
    offset: u64,
    len: usize,
    into: Box<[u8]>,
}

enum Completion {
    /// A read's buffer, given back with its first `len` bytes read.
    Read {
        ticket: u32,
        buf: Box<[u8]>,
        len: usize,
    },
    /// The task's spill op is served, or its growth granted (`ok`) or refused.
    Spill { ok: bool },
    /// The I/O operation failed.
    Failed(String),
}

/// What a task's run needs from the executor running it. The run itself, its session's steps
/// and its edges' moves, is the same on every executor (decision 2).
trait Host {
    /// Completions that have come for task `at`, oldest first.
    fn completions(&mut self, at: usize) -> VecDeque<Completion>;
    /// An event for each task of `tasks`, whose edges moved. Spurious wakes are fine.
    fn wake(&mut self, tasks: &[usize]);
    /// The next unit for scan `task`, `None` when its group has none left.
    fn claim(&mut self, task: u32) -> Result<Option<u32>, String>;
    /// A place in the I/O submission queue for a read of task `at`, taken before the read is
    /// (§5): `false` when none is free, and the task then waits for room.
    fn reserve(&mut self, at: usize) -> bool;
    /// Submit a read of task `at` into the place [`Host::reserve`] gave it.
    fn submit(&mut self, at: usize, read: Read);
    /// Task `at`'s spill op is served: complete it.
    fn spilled(&mut self, at: usize);
    /// Grant task `at` its growth from the pool, or refuse it, and complete the op with the
    /// answer: whether it was granted.
    fn grow(&mut self, at: usize, plan: GrowPlan) -> bool;
    /// Task `at` has grown: its growth's temporary bytes go back to the pool.
    fn grown(&mut self, at: usize);
    /// Another task failed, and the run stops.
    fn cancelled(&self) -> bool;
}

/// A task before its session opens: its program, its ports and their slots, and the ends of
/// its edges, which exist before it does (`edge.rs`).
struct Unopened<W> {
    id: u32,
    program: Vec<u8>,
    ports: TaskPorts,
    slots: Slots,
    outs: Vec<Out>,
    ins: Vec<In>,
    spill: Spill,
    sink: Option<W>,
}

impl<W> Unopened<W> {
    /// Open the task's session, on the thread that first runs it: tasks open in parallel, and
    /// a worker starts on its first task as soon as that one is open. Every floor was reserved
    /// before any task opened ([`prepare`]).
    fn open(self) -> Result<Task<W>, NativeError> {
        let opening = Instant::now();
        let mut measured = Measured::default();
        let session = measured
            .heap(|| {
                StreamPoolSession::open_graph(
                    &self.program,
                    self.ports.inputs,
                    self.ports.outputs,
                    self.slots.input as u32,
                    self.slots.output as u32,
                    BUDGET_SHARE,
                    RUN_PARTS,
                )
            })
            .map_err(|err| NativeError::Open {
                task: self.id,
                error: err.to_string(),
            })?;
        Ok(Task {
            id: self.id,
            session,
            ports: self.ports,
            outs: self.outs,
            ins: self.ins,
            spill: self.spill,
            sink: self.sink,
            measured: Measured {
                open_time: opening.elapsed(),
                open_bytes: measured.heap.max(0) as u64,
                ..measured
            },
        })
    }
}

impl<W> Slot<W> {
    /// The tier of the task in a slot an executor starts with: unopened or parked.
    fn tier(&self) -> u32 {
        match self {
            Slot::Unopened(unopened) => unopened.ports.tier,
            Slot::Parked(task) => task.ports.tier,
            Slot::Running | Slot::Ended(_) => u32::MAX,
        }
    }

    /// The task in a slot an executor has taken to run, opened here if it never ran.
    fn into_task(self) -> Result<Task<W>, NativeError> {
        match self {
            Slot::Unopened(unopened) => unopened.open(),
            Slot::Parked(task) => Ok(task),
            Slot::Running | Slot::Ended(_) => Err(NativeError::Scheduler(BadTransition {
                from: Run::Finished,
                to: "start, while another thread holds it or once ended",
            })),
        }
    }
}

impl<W: Write> Task<W> {
    /// End the finished task: keep what it measured and its sink's writer, flushed, and free
    /// the rest now. Nothing is in flight once a task finishes: its reads are applied, its
    /// spill ops completed, and the ends of its edges sent.
    fn end(self) -> Result<Ended<W>, NativeError> {
        let Task {
            id,
            session,
            spill,
            sink,
            measured,
            ..
        } = self;
        let pipeline = session.pipeline_stats();
        drop(session);
        let fail = |error: String| task_error(id, error);
        let spilled_bytes = spill.end().map_err(fail)?;
        let sink = match sink {
            Some(mut out) => {
                out.flush().map_err(|err| fail(format!("sink: {err}")))?;
                Some(out)
            }
            None => None,
        };
        Ok(Ended {
            id,
            measured,
            held: 0,
            pipeline,
            spilled_bytes,
            sink,
        })
    }

    /// Run while the task makes progress: whether it finished, every output taken and every
    /// stream's end sent.
    fn run_until_blocked(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        let mut wakes = Vec::new();
        loop {
            let mut progress = self.apply(host.completions(at))?;
            progress |= self.move_edges(&mut wakes)?;
            let stepped = Instant::now();
            let status = self.measured.heap(|| self.session.step(STEP_WORK));
            self.measured.step_time += stepped.elapsed();
            if status & STEP_FAILED != 0 {
                let error = self.session.error().unwrap_or("failed").to_string();
                return Err(task_error(self.id, error));
            }
            progress |= status & STEP_PROGRESS != 0;
            // A granted growth is done in the step after its answer is applied.
            if self.spill.growing && !self.spill.pending {
                self.spill.growing = false;
                host.grown(at);
            }
            progress |= self.take_read(at, host)?;
            if status & STEP_SPILL_EXEC != 0 {
                progress |= self.take_spill(at, host)?;
            }
            progress |= self.move_edges(&mut wakes)?;
            if !wakes.is_empty() {
                host.wake(&wakes);
                wakes.clear();
            }
            if status & STEP_FINISHED != 0 && self.outputs_done() {
                return Ok(true);
            }
            if !progress || host.cancelled() {
                return Ok(false);
            }
        }
    }

    fn apply(&mut self, completions: VecDeque<Completion>) -> Result<bool, NativeError> {
        let applied = !completions.is_empty();
        for completion in completions {
            let session = &mut self.session;
            let done = match completion {
                Completion::Read { ticket, buf, len } => self
                    .measured
                    .heap(|| session.read_give_back(ticket, buf, len)),
                Completion::Spill { ok } => {
                    self.spill.pending = false;
                    self.measured.heap(|| session.complete_spill(ok))
                }
                Completion::Failed(error) => return Err(task_error(self.id, error)),
            };
            done.map_err(|err| task_error(self.id, err))?;
        }
        Ok(applied)
    }

    /// Move buffers on each of the task's edge ends, noting each other end that has something
    /// new in `wakes`, and write a sink's output to its writer.
    fn move_edges(&mut self, wakes: &mut Vec<usize>) -> Result<bool, NativeError> {
        let moving = Instant::now();
        let mut any = false;
        let fail = |error: String| task_error(self.id, error);
        for out in &mut self.outs {
            let moved = out.moves(&mut self.session).map_err(fail)?;
            any |= moved.any;
            if moved.wake {
                wakes.push(out.to);
            }
        }
        for into in &mut self.ins {
            let moved = into.moves(&mut self.session).map_err(fail)?;
            any |= moved.any;
            self.measured.edge_moves += u64::from(moved.carried);
            if moved.wake {
                wakes.push(into.from);
            }
        }
        self.measured.edge_time += moving.elapsed();
        if let Some(sink) = &mut self.sink {
            let bytes = self.session.output(0);
            if !bytes.is_empty() {
                sink.write_all(bytes)
                    .map_err(|err| fail(format!("sink: {err}")))?;
                self.session
                    .output_release(0)
                    .map_err(|err| fail(err.to_string()))?;
                any = true;
            }
        }
        Ok(any)
    }

    /// Take the read the task offers: a claim is answered at once, a source read submitted
    /// into a place reserved first, with the task's own buffer lent to it.
    fn take_read(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        let (ticket, source, offset, len) = self.session.read_at();
        if len == 0 {
            return Ok(false);
        }
        let fail = |error: String| task_error(self.id, error);
        if source == CLAIM_SOURCE {
            self.session.take_read_at();
            let unit = host.claim(self.id).map_err(fail)?;
            let bytes = unit.unwrap_or(NO_UNIT).to_le_bytes().to_vec();
            let session = &mut self.session;
            self.measured
                .heap(|| session.complete_read_at(ticket, bytes))
                .map_err(|err| fail(err.to_string()))?;
            return Ok(true);
        }
        // A reserved place is filled by this read's `submit` and freed by its completion. The
        // only way out between is an error, which fails the run, so no place is left held
        // while the run goes on (stall detection counts them).
        if !host.reserve(at) {
            return Ok(false);
        }
        self.session.take_read_at();
        // Only a page copy reads into no buffer of its own, and none runs natively.
        let into = match self.session.read_lend(ticket) {
            Ok(Some(buf)) => buf,
            Ok(None) => return Err(fail("a read with no buffer of its own to land in".into())),
            Err(err) => return Err(fail(err.to_string())),
        };
        let read = Read {
            ticket,
            source: source as usize,
            offset,
            len: len as usize,
            into,
        };
        host.submit(at, read);
        Ok(true)
    }

    /// Serve the spill op the task offers, and have it completed: a growth from the pool, the
    /// rest from its runs. A put writes the reducer's write where it lies in its own block
    /// ([`RUN_PARTS`]), and a read lands in the reducer's own block.
    fn take_spill(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        if self.spill.pending {
            return Ok(false);
        }
        let id = self.id;
        let fail = |error: String| task_error(id, error);
        let (session, spill) = (&mut self.session, &mut self.spill);
        match session.spill_op() {
            SPILL_OP_GROW => {
                let plan = decode_grow(session.spill_append_bytes()).map_err(fail)?;
                spill.pending = true;
                spill.growing = host.grow(at, plan);
                return Ok(true);
            }
            SPILL_OP_RUN_PUT => {
                let put = decode_run_put_open(session.spill_append_bytes()).map_err(fail)?;
                let body = session.spill_run_upload_body();
                if body.len() as u64 != put.byte_length {
                    return Err(fail(format!(
                        "run {} part is {} bytes, not {}",
                        put.object_key,
                        body.len(),
                        put.byte_length
                    )));
                }
                spill.put(&put.object_key, body).map_err(fail)?;
            }
            SPILL_OP_RUN_COMMIT => {}
            SPILL_OP_RUN_READ => {
                let read = decode_run_read_open(session.spill_append_bytes()).map_err(fail)?;
                let len = read.length as usize;
                let slot = session
                    .spill_run_read_slot(len)
                    .map_err(|err| fail(err.to_string()))?;
                // SAFETY: the session lends `len` writable bytes at `slot` until
                // `complete_spill`, and this thread owns the session.
                let block = unsafe { std::slice::from_raw_parts_mut(slot, len) };
                spill
                    .read(&read.object_key, read.offset, block)
                    .map_err(fail)?;
            }
            op => return Err(fail(format!("unknown spill op {op}"))),
        }
        spill.pending = true;
        host.spilled(at);
        Ok(true)
    }

    fn outputs_done(&self) -> bool {
        (0..self.ports.outputs).all(|port| self.session.output_done(port) == 1)
            && self.outs.iter().all(|out| out.ended)
    }

    fn wait(&self) -> Wait {
        let filled = (0..self.ports.outputs).any(|port| self.session.output_len(port) > 0);
        if filled || self.outs.iter().any(|out| out.empty) {
            Wait::Output
        } else if self.ins.iter().any(|into| !into.closed) {
            Wait::Input
        } else {
            Wait::Nothing
        }
    }
}

/// Do `read` from `sources`: the I/O itself, on whichever thread runs it.
fn read(sources: &[Source], read: Read) -> Completion {
    let Read {
        ticket,
        source,
        offset,
        len,
        into,
    } = read;
    let Some(&from) = sources.get(source) else {
        return Completion::Failed(format!("read of source {source}, which the run lacks"));
    };
    let mut buf = into;
    let read = match buf.get_mut(..len) {
        Some(room) => from.read_exact_at(room, offset),
        None => Err(format!(
            "a {len}-byte read into a {}-byte buffer",
            buf.len()
        )),
    };
    match read {
        Ok(()) => Completion::Read { ticket, buf, len },
        Err(why) => Completion::Failed(format!("source {source}: {why}")),
    }
}

fn task_error(task: u32, err: impl core::fmt::Display) -> NativeError {
    NativeError::Task {
        task,
        error: err.to_string(),
    }
}

/// Of the ready tasks, the one of the earliest tier, then the first in plan order: scans first.
fn earliest_tier(ready: &[usize], tiers: &[u32]) -> Option<usize> {
    (0..ready.len()).min_by_key(|i| (tiers[ready[*i]], ready[*i]))
}

/// A small seeded generator, so a seed names one interleaving on every machine.
struct SplitMix(u64);

impl SplitMix {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

#[cfg(test)]
mod tests;
