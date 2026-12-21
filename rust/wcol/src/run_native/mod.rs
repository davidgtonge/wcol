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
//! - **I/O is the I/O pool's** ([`Io`]): a source read, or a spill put or read, takes a place in
//!   its bounded submission queue, its buffer lent with it until it completes, so no worker
//!   waits on a file: the task waits on its op while the worker runs another, and the op's
//!   completion queues the task again.
//! - **A task's memory goes when it ends:** its session, edge ends and spill file are dropped
//!   then, not when the graph ends, and only what it measured is kept ([`Ended`]).
//! - **Memory is a budget** ([`memory`]): every task's floor is reserved before any opens, and
//!   a reducer whose table fills asks the rest of the budget for more, spilling if refused.
//! - **Time** is measured where it goes: opening the sessions, each task's steps, and the
//!   host's buffer moves on edges (`native_bench`, native-host.md stage 0).
//! - **A process may run part of a graph** ([`Part`]): the multiprocess host (`run_procs`) runs
//!   the tasks a placement puts in each process on this threaded executor, and an edge that
//!   crosses to another process is an edge in each, whose far half a transport moves
//!   ([`Crossing`]), waking tasks from outside the executor ([`Outside`]).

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
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::time::{Duration, Instant};

use crate::alloc_track;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::tasks::reduce::frame_bytes;
use wcol_exec::tasks::reduce::program::SpillTarget;
use wcol_exec::tasks::{finalise, reduce, scan};
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::{
    decode_grow, decode_run_put_open, decode_run_read_open, GrowPlan, RunParts, SPILL_OP_GROW,
    SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};
use wcol_exec::transport::stream_pool::{
    PipelineStats, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_plan::plan::execution_graph::{
    decode_task_program, ExecutionPlan, ExecutionTask, SlotId, TaskProgram,
};

use claims::Claims;
use edge::{In, Out};
pub use edge::{Item, Receiving, Ring, Sending};
pub use memory::Memory;
use memory::{Floor, Pool, Unsizable};
pub use run::{BadTransition, Run};
pub use single::Order;
use spill::{Lent, Spill, SpillDir, SpillIo};
pub use threads::{outside, Event, Events, Outside, Probed};
pub use threads::{Threads, IO_PLACES};
use wiring::{least_frame, wire, TaskPorts, Wiring};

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
    /// Time the tasks' spill puts and reads were out, from submission until the I/O pool had
    /// done them, summed across tasks: what the tasks waited on files.
    pub spill_wait: Duration,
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
    /// Bytes each task's input edges carried to it, in plan order: a root's are what its
    /// producers sent it.
    pub task_input_bytes: Vec<u64>,
    /// Bytes each task published on its output edges, in plan order.
    pub task_output_bytes: Vec<u64>,
    /// The budget, the floors reserved from it, and the growths granted from the rest.
    pub memory: Memory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeError {
    /// Not a graph, or one whose edges the ports cannot carry.
    Graph(String),
    /// The host could not do what the run needs of it: open a source, start a thread,
    /// remove its spill directory.
    Host(String),
    /// A task did not open: its own error, or its host's (a host's is unclassed, a [`ErrorClass::Bug`]).
    Open {
        task: u32,
        error: WcolError,
    },
    /// A task failed, or its host answered it wrongly: as [`Self::Open`].
    Task {
        task: u32,
        error: WcolError,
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
    /// The connection to another process of the run failed here: that process broke its
    /// protocol, or an edge it carries failed.
    Peer {
        process: u32,
        error: String,
    },
    /// The connection to another process of the run closed, or its socket failed: what that
    /// process's end, whatever ended it, looks like from here.
    Closed {
        process: u32,
        error: String,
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
            Self::Host(why) => write!(f, "host: {why}"),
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
            Self::Peer { process, error } | Self::Closed { process, error } => {
                write!(f, "process {process}: {error}")
            }
        }
    }
}

impl NativeError {
    /// What the failure means for the job: a task's error keeps the class it was given.
    pub fn class(&self) -> ErrorClass {
        match self {
            Self::Open { error, .. } | Self::Task { error, .. } => error.class(),
            // The same graph's floors exceed the same budget again.
            Self::OverBudget { .. } => ErrorClass::Refused,
            Self::Host(_) | Self::Peer { .. } | Self::Closed { .. } => ErrorClass::Retryable,
            Self::Graph(_) | Self::Stalled { .. } | Self::Scheduler(_) | Self::OverHeld { .. } => {
                ErrorClass::Bug
            }
        }
    }
}

impl From<NativeError> for WcolError {
    fn from(error: NativeError) -> Self {
        WcolError::new(error.class(), error.to_string())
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
    let executor = executor.into();
    let (prepared, _) = prepare(exec, budget, Part::Whole, executor, sink)?;
    match executor {
        Executor::Single(order) => {
            let Prepared {
                tasks,
                claims,
                pool,
                spill_dir,
            } = prepared;
            let (tasks, memory) = single::run(tasks, claims, pool, sources, order)?;
            finish_run(tasks, Waited::default(), memory, spill_dir)
        }
        Executor::Threads(threads) => run_threads(prepared, sources, threads, None),
    }
}

/// Run `prepared` on the threaded executor, its crossing edges' events coming from `outside`:
/// what it measured, once every task has ended.
pub fn run_threads<W: Write + Send>(
    prepared: Prepared<W>,
    sources: &[Source<'_>],
    threads: Threads,
    outside: Option<Outside>,
) -> Result<NativeRun<W>, NativeError> {
    let Prepared {
        tasks,
        claims,
        pool,
        spill_dir,
    } = prepared;
    let (tasks, waited, memory) = threads::run(tasks, claims, pool, sources, threads, outside)?;
    finish_run(tasks, waited, memory, spill_dir)
}

/// Time threads waited: for a task to run, and for the scheduler's lock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Waited {
    idle: Duration,
    lock: Duration,
}

/// The places in an executor's I/O submission queue: none on one thread, which runs its I/O
/// as it is submitted.
fn io_places(executor: Executor) -> usize {
    match executor {
        Executor::Single(_) => 0,
        Executor::Threads(threads) => threads.io_places.max(1),
    }
}

/// The growths an executor's tasks may move at once: one a worker, as a growth's old buffer is
/// held only within the step that grows, on the worker that runs it.
fn movers(executor: Executor) -> u64 {
    match executor {
        Executor::Single(_) => 1,
        Executor::Threads(threads) => threads.workers.max(1) as u64,
    }
}

/// `exec`'s tasks' floors and the host's own structures, summed, if within `budget`: what the
/// host reserves before it opens any task on `executor` (`docs/native-host.md` section 6), its
/// I/O queue's places included. Each floor counts its task's slots, so an edge, its producer's
/// output slot and its consumer's input slot, is not counted again.
pub fn check_budget(
    exec: &ExecutionPlan,
    executor: impl Into<Executor>,
    budget: u64,
) -> Result<u64, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let (_, pool) = reserve(tasks, &wiring, |_| true, executor.into(), budget)?;
    Ok(pool.memory().floors + pool.memory().host)
}

/// The encoded program of each task `here` takes (by plan index), its table sized to its share
/// of `budget` ([`memory::size_tables`]), and the pool left once the host's own structures for
/// them and their floors are reserved from `budget`. The host holds both channels of every edge
/// with an end here: a crossing edge's far half is the link's; and `executor`'s I/O submission
/// queue.
///
/// Every table's share comes from the planned floors (section 6): a table's floor counts its
/// opening size, not its share. Each sized table's floor and growth fit its planned floor and
/// its share ([`reduce::share_target`]), so the sized floors fit the budget, and the pool holds
/// every table grown to its share at once, with one move a worker beside them.
fn reserve(
    tasks: &[ExecutionTask],
    wiring: &Wiring,
    here: impl Fn(usize) -> bool,
    executor: Executor,
    budget: u64,
) -> Result<(Vec<Vec<u8>>, Pool), NativeError> {
    let edges = wiring
        .wires
        .iter()
        .filter(|wire| here(wire.from) || here(wire.to))
        .count();
    reserve_edges(tasks, wiring, here, edges, executor, budget)
}

/// [`reserve`], the host holding the channels of `edges` edges.
fn reserve_edges(
    tasks: &[ExecutionTask],
    wiring: &Wiring,
    here: impl Fn(usize) -> bool,
    edges: usize,
    executor: Executor,
    budget: u64,
) -> Result<(Vec<Vec<u8>>, Pool), NativeError> {
    let mine: Vec<usize> = (0..tasks.len()).filter(|&at| here(at)).collect();
    let opened = |at: usize| {
        move |error: String| NativeError::Open {
            task: tasks[at].id,
            error: error.into(),
        }
    };
    let floor_of = |at: usize, program: &TaskProgram| {
        task_floor(program, &wiring.tasks[at], wiring.slots[at]).map_err(opened(at))
    };
    let mut floors = mine
        .iter()
        .map(|&at| floor_of(at, &tasks[at].program))
        .collect::<Result<Vec<_>, _>>()?;
    let tables = mine
        .iter()
        .map(|&at| table_config(&tasks[at].program, wiring.slots[at]).map_err(opened(at)))
        .collect::<Result<Vec<_>, _>>()?;
    let mut programs: Vec<Vec<u8>> = mine.iter().map(|&at| tasks[at].program.encode()).collect();
    // A sized program encodes as long as its planned one: only its spill target changes.
    let host = host_bytes(
        programs.iter().map(Vec::capacity),
        edges,
        io_places(executor),
    );
    let planned = floors
        .iter()
        .fold(0u64, |sum, floor| sum.saturating_add(floor.bytes));
    let sized =
        memory::size_tables(&tables, budget, planned, host, movers(executor)).map_err(|why| {
            match why {
                Unsizable::OverBudget => NativeError::OverBudget {
                    floors: planned.saturating_add(host),
                    budget,
                },
                Unsizable::Table { at, error } => opened(mine[at])(format!("{error:?}")),
            }
        })?;
    // Only a sized table's program changes: its floor is counted, and it is encoded, again.
    for (i, (table, &at)) in sized.iter().zip(&mine).enumerate() {
        let Some(table) = table else {
            continue;
        };
        let program = with_target(&tasks[at].program, table.target);
        floors[i] = Floor {
            share: reducer_on_share(&tasks[at].program),
            ..floor_of(at, &program)?
        };
        let encoded = program.encode();
        debug_assert_eq!(encoded.capacity(), programs[i].capacity());
        programs[i] = encoded;
    }
    Ok((programs, Pool::new(budget, host, floors)?))
}

/// The config of the table `program`'s task holds, which the host sizes to a share: a
/// reducer's that spills, or a merging finaliser's; `None` for any other task.
fn table_config(program: &TaskProgram, slots: Slots) -> Result<Option<reduce::Config>, String> {
    match program {
        TaskProgram::Reducer(reducer) if reducer.spill.is_some() => {
            reduce::config(reducer, BUDGET_SHARE, frame_bytes(slots.output))
                .map(Some)
                .map_err(|e| format!("{e:?}"))
        }
        TaskProgram::Finaliser(finaliser) => match finaliser.input {
            finalise::FinaliseInput::Merge { spill_target, .. } => {
                finalise::config(finaliser, spill_target, BUDGET_SHARE)
                    .map(Some)
                    .map_err(|e| format!("{e:?}"))
            }
            finalise::FinaliseInput::Stream | finalise::FinaliseInput::Rows => Ok(None),
        },
        TaskProgram::Reducer(_) | TaskProgram::Scan(_) => Ok(None),
    }
}

/// Whether `program` is a reducer whose table its host sizes to a share
/// ([`SpillTarget::HostShare`]), and so grows as other tasks end ([`memory::Ended`]); not one
/// whose target the plan fixed.
fn reducer_on_share(program: &TaskProgram) -> bool {
    matches!(program, TaskProgram::Reducer(r) if matches!(r.spill, Some((SpillTarget::HostShare, _))))
}

/// `program` with its table's spill target `target`, a program [`table_config`] gives a table.
fn with_target(program: &TaskProgram, target: u64) -> TaskProgram {
    match program {
        TaskProgram::Reducer(reducer) => {
            TaskProgram::Reducer(reduce::program::HashReducerProgram {
                spill: reducer
                    .spill
                    .map(|(_, partition)| (SpillTarget::Bytes(target), partition)),
                ..reducer.clone()
            })
        }
        TaskProgram::Finaliser(finaliser) => match finaliser.input {
            finalise::FinaliseInput::Merge {
                partition, having, ..
            } => TaskProgram::Finaliser(finalise::FinaliseProgram {
                input: finalise::FinaliseInput::Merge {
                    spill_target: SpillTarget::Bytes(target),
                    partition,
                    having,
                },
                ..finaliser.clone()
            }),
            finalise::FinaliseInput::Stream | finalise::FinaliseInput::Rows => program.clone(),
        },
        TaskProgram::Scan(_) => program.clone(),
    }
}

/// What the host holds itself (section 6): each task's encoded program, `programs` the bytes of
/// each, and scheduling state, each edge's channels, and the I/O pool's submission queue, a job
/// a place. Every buffer they carry is a task's, counted in its floor: the I/O pool holds no buffer
/// of its own, only the scans' read buffers and the reducers' blocks lent to its jobs.
fn host_bytes(programs: impl Iterator<Item = usize>, edges: usize, places: usize) -> u64 {
    let (count, encoded) = programs.fold((0u64, 0u64), |(count, bytes), program| {
        (count + 1, bytes + program as u64)
    });
    let queue = places * size_of::<(usize, Io)>();
    encoded + count * TASK_HOST_BYTES + edges as u64 * EDGE_HOST_BYTES + queue as u64
}

/// Each of `exec`'s tasks' tier, in plan order: its longest path from a scan.
pub(crate) fn tiers(exec: &ExecutionPlan) -> Result<Vec<u32>, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    Ok(wiring.tasks.iter().map(|ports| ports.tier).collect())
}

/// What each of `processes` reserves before any of its tasks opens, with `exec`'s tasks on
/// `place` (by plan index): its tasks' floors and the host's structures for them, as
/// [`prepare`] reserves them from its budget.
pub(crate) fn reserved(
    exec: &ExecutionPlan,
    place: &[u32],
    processes: u32,
) -> Result<Vec<u64>, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    (0..processes)
        .map(|process| {
            let here = |at| place[at] == process;
            // Unbounded, a budget sizes no table below its plan: only the queue's places count.
            let executor = Executor::Threads(Threads::new(1));
            let (_, pool) = reserve(tasks, &wiring, here, executor, u64::MAX)?;
            Ok(pool.memory().floors + pool.memory().host)
        })
        .collect()
}

/// A task's floor, and the part of it in its output slots.
fn task_floor(program: &TaskProgram, ports: &TaskPorts, slots: Slots) -> Result<Floor, String> {
    Ok(Floor {
        bytes: floor(program, ports, slots)? as u64,
        outputs: (ports.outputs as u64).saturating_mul(slots.output as u64),
        share: false,
    })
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

/// The tasks one process runs, none open yet, with its scans' claim queues, the pool left once
/// the host's structures and every task's floor are reserved, and the directory their spill
/// runs go to.
pub struct Prepared<W> {
    tasks: Vec<Slot<W>>,
    claims: Claims,
    pool: Pool,
    spill_dir: SpillDir,
}

/// Which of a graph's tasks this process runs.
pub(crate) enum Part<'a> {
    /// Every task.
    Whole,
    /// The tasks `place` (by plan index) puts on process `here`; `ring` gives each edge that
    /// crosses to another process the transport's doorbell, by the edge's index among the
    /// graph's edges, the other task's process, and which end is here.
    Placed {
        place: &'a [u32],
        here: u32,
        ring: &'a mut dyn FnMut(usize, u32, Here) -> Ring,
    },
}

/// Which end of a crossing edge is in this process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Here {
    Producer,
    Consumer,
}

/// An edge between a task here and a task in another process.
pub(crate) struct Crossing {
    /// Its index among the graph's edges, the same in every process.
    pub wire: usize,
    /// The task here, by its index among this process's tasks.
    pub task: usize,
    /// The other task's process.
    pub process: u32,
    /// The transport's half of its queues.
    pub far: Far,
}

pub(crate) enum Far {
    /// The producer is here.
    Sending(Sending),
    /// The consumer is here.
    Receiving(Receiving),
}

impl Part<'_> {
    fn is_here(&self, at: usize) -> bool {
        match self {
            Part::Whole => true,
            Part::Placed { place, here, .. } => place[at] == *here,
        }
    }
}

/// Reserve the host's structures, `executor`'s I/O submission queue among them, and
/// the floor of every task `part` puts here from `budget` ([`reserve`]), so a part refused opens
/// nothing, then make each task, its ports the size of its edges and a sink with its writer, and
/// give each edge's ends to its tasks: both, between two tasks here, or one, and the transport's
/// half as a [`Crossing`], between a task here and one elsewhere. A task opens on the thread
/// that first runs it ([`Unopened::open`]).
pub(crate) fn prepare<W: Write>(
    exec: &ExecutionPlan,
    budget: u64,
    mut part: Part<'_>,
    executor: Executor,
    mut sink: impl FnMut(u32) -> W,
) -> Result<(Prepared<W>, Vec<Crossing>), NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    if let Part::Placed { place, .. } = &part {
        if place.len() != tasks.len() {
            return Err(NativeError::Graph(format!(
                "{} tasks placed of {}",
                place.len(),
                tasks.len()
            )));
        }
    }
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    // Each task's index among this process's tasks.
    let mut here = 0;
    let local: Vec<Option<usize>> = (0..tasks.len())
        .map(|at| {
            part.is_here(at).then(|| {
                here += 1;
                here - 1
            })
        })
        .collect();
    let mine = |at: &usize| local[*at].is_some();
    let (programs, pool) = reserve(tasks, &wiring, |at| mine(&at), executor, budget)?;
    let spill_dir = SpillDir::new();
    let mut unopened: Vec<Unopened<W>> = tasks
        .iter()
        .zip(wiring.tasks)
        .zip(wiring.slots)
        .enumerate()
        .filter(|(at, _)| mine(at))
        .zip(programs)
        .map(|((_, ((task, ports), slots)), program)| Unopened {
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
    let mut crossings = Vec::new();
    for (index, wire) in wiring.wires.iter().enumerate() {
        match (local[wire.from], local[wire.to], &mut part) {
            (Some(from), Some(to), _) => {
                let (out, into) = edge::edge(from, wire.output, to, wire.input);
                unopened[to].ins.push(into);
                unopened[from].outs.push(out);
            }
            (Some(from), None, Part::Placed { place, ring, .. }) => {
                let process = place[wire.to];
                let (out, far) = edge::sending(wire.output, ring(index, process, Here::Producer));
                unopened[from].outs.push(out);
                crossings.push(Crossing {
                    wire: index,
                    task: from,
                    process,
                    far: Far::Sending(far),
                });
            }
            (None, Some(to), Part::Placed { place, ring, .. }) => {
                let process = place[wire.from];
                let (far, into) = edge::receiving(wire.input, ring(index, process, Here::Consumer));
                unopened[to].ins.push(into);
                crossings.push(Crossing {
                    wire: index,
                    task: to,
                    process,
                    far: Far::Receiving(far),
                });
            }
            // Neither end is here; or, for the whole graph, both are.
            _ => {}
        }
    }
    let claims = Claims::new(
        tasks
            .iter()
            .enumerate()
            .filter(|(at, _)| mine(at))
            .map(|(_, task)| task),
    );
    let prepared = Prepared {
        tasks: unopened.into_iter().map(Slot::Unopened).collect(),
        claims,
        pool,
        spill_dir,
    };
    Ok((prepared, crossings))
}

/// A task alone in this process, each of its edges crossing to another: the container reducer
/// (`wcol-reducer-server`), whose scans and finaliser run elsewhere. It runs on the threaded
/// executor as a placed part of a graph does ([`run_threads`]), its transport waking it from
/// outside ([`outside`]) as it moves each edge's far half.
pub struct Alone {
    pub prepared: Prepared<io::Sink>,
    /// Each input port's far half, by port: the transport publishes what the port's producer
    /// sends into the buffers it gives back.
    pub inputs: Vec<Receiving>,
    /// Each output port's far half, by port: the transport sends what the task publishes, and
    /// gives each buffer back.
    pub outputs: Vec<Sending>,
}

/// Task `program`, as [`TaskProgram::encode`] encodes it, alone with `inputs` input and
/// `outputs` output ports, each an edge to another process whose transport `ring` gives a
/// doorbell, by the end here and its port: reserved from `budget` as [`prepare`] reserves a
/// part's tasks. No edge within this process sizes its ports, so they are its share of the
/// port budget ([`Slots::for_ports`]), an output at least its longest whole frame, as an
/// edge's is ([`edge_bytes`]); what reaches an input comes cut, however its producer framed
/// it, and the task carries the frames cut.
///
/// [`edge_bytes`]: wcol_exec::transport::port_budget::edge_bytes
pub fn alone(
    program: &[u8],
    inputs: u32,
    outputs: u32,
    budget: u64,
    executor: Executor,
    mut ring: impl FnMut(Here, u32) -> Ring,
) -> Result<Alone, NativeError> {
    let graph = |error: String| NativeError::Graph(error);
    let task = ExecutionTask {
        id: 0,
        slot: SlotId(0),
        program: decode_task_program(program).map_err(|err| graph(err.to_string()))?,
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    };
    let ports = TaskPorts {
        inputs,
        outputs,
        sink: false,
        tier: 0,
    };
    let share = Slots::for_ports(inputs as usize, outputs as usize);
    let slots = Slots {
        input: share.input,
        output: share.output.max(least_frame(&task).map_err(graph)?),
    };
    let wiring = Wiring {
        tasks: vec![ports.clone()],
        wires: Vec::new(),
        slots: vec![slots],
    };
    let tasks = std::slice::from_ref(&task);
    let edges = (inputs + outputs) as usize;
    let (programs, pool) = reserve_edges(tasks, &wiring, |_| true, edges, executor, budget)?;
    let program = programs
        .into_iter()
        .next()
        .ok_or_else(|| graph("no program reserved for the task".into()))?;
    let (far_inputs, ins) = (0..inputs)
        .map(|port| edge::receiving(port, ring(Here::Consumer, port)))
        .unzip();
    let (outs, far_outputs) = (0..outputs)
        .map(|port| edge::sending(port, ring(Here::Producer, port)))
        .unzip();
    let spill_dir = SpillDir::new();
    let unopened = Unopened {
        id: task.id,
        program,
        ports,
        slots,
        outs,
        ins,
        spill: spill_dir.spill(task.id),
        sink: None,
    };
    let prepared = Prepared {
        tasks: vec![Slot::Unopened(unopened)],
        claims: Claims::new(tasks),
        pool,
        spill_dir,
    };
    Ok(Alone {
        prepared,
        inputs: far_inputs,
        outputs: far_outputs,
    })
}

/// What the run measured, from its tasks' ends in plan order, and each sink's writer, once its
/// spill directory is removed: an error if, counted, a task's heap passed what it held of the
/// budget.
fn finish_run<W>(
    tasks: Vec<Ended<W>>,
    waited: Waited,
    memory: Memory,
    spill_dir: SpillDir,
) -> Result<NativeRun<W>, NativeError> {
    spill_dir.remove().map_err(NativeError::Host)?;
    let mut run = NativeRun {
        sinks: Vec::new(),
        spilled_bytes: 0,
        spill_wait: Duration::ZERO,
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
        task_input_bytes: Vec::with_capacity(tasks.len()),
        task_output_bytes: Vec::with_capacity(tasks.len()),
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
        run.task_input_bytes.push(task.measured.input_bytes);
        run.task_output_bytes.push(task.measured.output_bytes);
        run.open_time += task.measured.open_time;
        run.step_time.push(task.measured.step_time);
        run.task_open_bytes.push(task.measured.open_bytes);
        run.edge_time += task.measured.edge_time;
        run.edge_moves += task.measured.edge_moves;
        run.spilled_bytes += task.spilled_bytes;
        run.spill_wait += task.measured.spill_wait;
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
    /// Bytes of those buffers.
    input_bytes: u64,
    /// Bytes of the buffers its output ports published.
    output_bytes: u64,
    /// Time its spill puts and reads were out, until done.
    spill_wait: Duration,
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

/// I/O a task submitted to the I/O pool, with the task's own buffer it reads into or writes
/// from, lent until it completes.
enum Io {
    Read(Read),
    /// A spill put or read, and when it was submitted.
    Spill {
        io: SpillIo,
        submitted: Instant,
    },
}

/// A read a task submitted, by source and byte range, and the task's own buffer it lands in.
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
    /// The task's spill op is served, `waited` after it was submitted, or its growth granted
    /// (`ok`) or refused.
    Spill { ok: bool, waited: Duration },
    /// The I/O operation failed.
    Failed(String),
    /// The host has these bytes more for the task's table than it opened with
    /// ([`StreamPoolSession::raise`]).
    Raise(u64),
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
    /// A task's pass made progress.
    fn progressed(&mut self);
    /// A place in the I/O submission queue for I/O of task `at`, a read or a spill op, taken
    /// before the op is (§5): `false` when none is free, and the task then waits for room.
    fn reserve(&mut self, at: usize) -> bool;
    /// Submit I/O of task `at` into the place [`Host::reserve`] gave it.
    fn submit(&mut self, at: usize, io: Io);
    /// Task `at`'s spill op needs no I/O: complete it.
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
    /// Open the task's session, on the thread that first runs it, and what opening measured:
    /// tasks open in parallel, and a worker starts on its first task as soon as that one is
    /// open. Every floor was reserved before any task opened ([`prepare`]).
    fn session(&self) -> Result<(StreamPoolSession, Measured), NativeError> {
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
            .map_err(|error| NativeError::Open {
                task: self.id,
                error,
            })?;
        measured.open_time = opening.elapsed();
        measured.open_bytes = measured.heap.max(0) as u64;
        Ok((session, measured))
    }

    /// The task, with its session open, and its edges' producer ends in port order: each port
    /// has one ([`wiring`]).
    fn opened(mut self, (session, measured): (StreamPoolSession, Measured)) -> Task<W> {
        self.outs.sort_unstable_by_key(|out| out.port);
        Task {
            id: self.id,
            session,
            ports: self.ports,
            outs: self.outs,
            ins: self.ins,
            spill: self.spill,
            sink: self.sink,
            measured,
        }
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

    /// Take the task in a slot an executor runs, opened here if it never ran, and leave the
    /// slot `Running`. A task that fails to open stays in its slot with its edge ends, as one
    /// that fails running stays parked with its: the run fails before they drop, so no
    /// neighbour fails first at an end gone.
    fn take_task(&mut self) -> Result<Task<W>, NativeError> {
        let opened = match self {
            Slot::Unopened(unopened) => Some(unopened.session()?),
            Slot::Parked(_) | Slot::Running | Slot::Ended(_) => None,
        };
        match (std::mem::replace(self, Slot::Running), opened) {
            (Slot::Unopened(unopened), Some(opened)) => Ok(unopened.opened(opened)),
            (Slot::Parked(task), None) => Ok(task),
            (taken, _) => {
                *self = taken;
                Err(NativeError::Scheduler(BadTransition {
                    from: Run::Finished,
                    to: "start, while another thread holds it or once ended",
                }))
            }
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
                let error = self.session.error().cloned();
                return Err(task_error(self.id, error.unwrap_or("failed".into())));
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
            if progress {
                host.progressed();
            }
            // A task with a spill op out holds its session until the op completes.
            if status & STEP_FINISHED != 0 && !self.spill.pending && self.outputs_done() {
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
                Completion::Spill { ok, waited } => {
                    self.spill.pending = false;
                    self.measured.spill_wait += waited;
                    self.measured.heap(|| session.complete_spill(ok))
                }
                Completion::Failed(error) => return Err(task_error(self.id, error)),
                Completion::Raise(bytes) => {
                    session.raise(usize::try_from(bytes).unwrap_or(usize::MAX));
                    Ok(())
                }
            };
            done.map_err(|err| task_error(self.id, err))?;
        }
        Ok(applied)
    }

    /// Move buffers on the task's edge ends, noting each other end that has something new in
    /// `wakes`, and write a sink's output to its writer. Only output ports with news move
    /// ([`StreamPoolSession::changed_output`]): the others have nothing to move.
    fn move_edges(&mut self, wakes: &mut Vec<usize>) -> Result<bool, NativeError> {
        let moving = Instant::now();
        let mut any = false;
        let id = self.id;
        let fail = |error: String| task_error(id, error);
        while let Some(port) = self.session.changed_output() {
            // `outs` is in port order ([`Unopened::opened`]); a sink's port 0 has none.
            let Ok(at) = self.outs.binary_search_by_key(&port, |out| out.port) else {
                any |= self.write_sink(port)?;
                continue;
            };
            let out = &mut self.outs[at];
            let moved = out.moves(&mut self.session).map_err(fail)?;
            any |= moved.any;
            self.measured.output_bytes += moved.carried as u64;
            if moved.wake {
                out.to.tell(wakes);
            }
        }
        for into in &mut self.ins {
            let moved = into.moves(&mut self.session).map_err(fail)?;
            any |= moved.any;
            self.measured.edge_moves += u64::from(moved.carried > 0);
            self.measured.input_bytes += moved.carried as u64;
            if moved.wake {
                into.from.tell(wakes);
            }
        }
        self.measured.edge_time += moving.elapsed();
        Ok(any)
    }

    /// Write what a sink's `port` holds to its writer: whether there was anything. A port with
    /// neither an edge nor a sink keeps what it holds, and its task waits ([`Self::wait`]).
    fn write_sink(&mut self, port: u32) -> Result<bool, NativeError> {
        let fail = |error: String| task_error(self.id, error);
        let Some(sink) = self.sink.as_mut().filter(|_| port == 0) else {
            return Ok(false);
        };
        let bytes = self.session.output(port);
        if bytes.is_empty() {
            return Ok(false);
        }
        sink.write_all(bytes)
            .map_err(|err| fail(format!("sink: {err}")))?;
        self.session
            .output_release(port)
            .map_err(|err| task_error(self.id, err))?;
        Ok(true)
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
                .map_err(|err| task_error(self.id, err))?;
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
            Err(err) => return Err(task_error(self.id, err)),
        };
        let read = Read {
            ticket,
            source: source as usize,
            offset,
            len: len as usize,
            into,
        };
        host.submit(at, Io::Read(read));
        Ok(true)
    }

    /// Take the spill op the task offers: a growth is answered from the pool and a commit at
    /// once, and a put or read goes to the I/O pool, into a place reserved first. A put writes
    /// the reducer's write where it lies in its own block ([`RUN_PARTS`]), and a read lands in
    /// the reducer's own block: each lent until the op completes ([`Lent`]).
    fn take_spill(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        if self.spill.pending {
            return Ok(false);
        }
        let id = self.id;
        let fail = |error: String| task_error(id, error);
        let (session, spill) = (&mut self.session, &mut self.spill);
        let io = match session.spill_op() {
            SPILL_OP_GROW => {
                let plan = decode_grow(session.spill_append_bytes()).map_err(fail)?;
                spill.pending = true;
                spill.growing = host.grow(at, plan);
                return Ok(true);
            }
            // Each part is written once its put completes, and nothing syncs a run that lives
            // only as long as its task.
            SPILL_OP_RUN_COMMIT => {
                spill.pending = true;
                host.spilled(at);
                return Ok(true);
            }
            // As for a read, a place first: with none, the op waits, not taken, for room. The
            // place is filled by the op's `submit` below and freed by its completion, the run
            // failing on any error between.
            SPILL_OP_RUN_PUT | SPILL_OP_RUN_READ if !host.reserve(at) => return Ok(false),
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
                let from = Lent::new(body.as_ptr().cast_mut(), body.len()).map_err(fail)?;
                spill.put(&put.object_key, from).map_err(fail)?
            }
            SPILL_OP_RUN_READ => {
                let read = decode_run_read_open(session.spill_append_bytes()).map_err(fail)?;
                let len = read.length as usize;
                let slot = session
                    .spill_run_read_slot(len)
                    .map_err(|err| task_error(id, err))?;
                let into = Lent::new(slot, len).map_err(fail)?;
                spill
                    .read(&read.object_key, read.offset, into)
                    .map_err(fail)?
            }
            op => return Err(fail(format!("unknown spill op {op}"))),
        };
        spill.pending = true;
        let submitted = Instant::now();
        host.submit(at, Io::Spill { io, submitted });
        Ok(true)
    }

    /// Every stream's end sent, and a sink's output written: an edge's end is sent only once
    /// its port is done.
    fn outputs_done(&self) -> bool {
        let sunk = self.sink.is_none() || self.session.output_done(0) == 1;
        sunk && self.outs.iter().all(|out| out.ended)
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

/// Run `io`, reading `sources`: the I/O itself, on whichever thread runs it.
fn run_io(sources: &[Source], io: Io) -> Completion {
    match io {
        Io::Read(job) => read(sources, job),
        Io::Spill { io, submitted } => match io.run() {
            Ok(()) => Completion::Spill {
                ok: true,
                waited: submitted.elapsed(),
            },
            Err(why) => Completion::Failed(why),
        },
    }
}

/// Do `read` from `sources`.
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

fn task_error(task: u32, error: impl Into<WcolError>) -> NativeError {
    NativeError::Task {
        task,
        error: error.into(),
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
