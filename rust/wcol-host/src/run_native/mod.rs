//! `run_native`: every task of an execution graph in one process, through `StreamPoolSession`,
//! the entry Workers use. One runner with two executors (`docs/native-host.md` decision 2,
//! section 8): [`run_native`] on one thread, or on a pool of workers ([`Executor`]). Both run
//! each task with the same loop, over the same table of tasks ([`table`], [`run`]) and edges
//! ([`edge`]); they differ only in what synchronises the scheduling state, and in where I/O
//! runs ([`Host`](task::Host)).
//!
//! - **A task runs until blocked:** it applies its completions, moves its edges' buffers,
//!   steps, takes any offered read or spill op, and moves buffers again, while any of that made
//!   progress (Workers' idle rule, `run` in `stream-pool.ts`).
//! - **A run that cannot go on fails:** when no task is runnable or running and no I/O is
//!   outstanding, but tasks are unfinished, it is [`NativeError::Stalled`], with what each
//!   task waits on.
//! - **Edges move buffers; the host copies no frame byte** (native-host.md §4). Each task owns
//!   its edges' ends, and moves only those, so nothing guards a session while it steps.
//! - **Reads** are byte ranges of a [`Source`], a file read in place (`pread`) or from elsewhere
//!   ([`RangeRead`]), landing in the scan's own buffer, lent out and given back as edge buffers are (copy 1 stays gone off the
//!   worker's thread); claims are answered inline from [`claims`]; spill runs go to a temporary
//!   file per task ([`spill`]).
//! - **I/O is the I/O pool's** ([`Io`](io::Io)): a source read, or a spill put or read, takes a place in
//!   its bounded submission queue, its buffer lent with it until it completes, so no worker
//!   waits on a file: the task waits on its op while the worker runs another, and the op's
//!   completion queues the task again.
//! - **A task's memory goes when it ends:** its session, edge ends and spill file are dropped
//!   then, not when the graph ends, and only what it measured is kept ([`Ended`](measure::Ended)).
//! - **Memory is a budget** ([`memory`]): every task's floor is reserved before any opens, and
//!   a reducer whose table fills, or a window or join with more rows to hold, asks the rest of the
//!   budget for more, spilling if refused. The scans of a graph with no table take turns where
//!   the budget does not hold them all.
//! - **Time** is measured where it goes: opening the sessions, and each task's passes
//!   (`native_bench`, native-host.md stage 0).
//! - **A process may run one task alone** ([`alone`]): the reducer server's, on this threaded
//!   executor. Each of its edges crosses to another process, and a transport moves the edge's far
//!   half, waking the task from outside the executor ([`Outside`]).

mod claims;
mod edge;
mod error;
mod events;
mod floors;
mod io;
mod measure;
mod memory;
mod pick;
mod run;
mod single;
mod spill;
mod table;
mod task;
mod threads;
mod wiring;

use std::io::Write;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_exec::tasks::scan::program::ScanInput;
use wcol_plan::plan::execution_graph::{
    decode_task_program, ExecutionGraph, ExecutionPlan, ExecutionTask, SlotId, TaskProgram,
};

use claims::Claims;
use edge::{In, Out, Outs};
pub use edge::{Item, Receiving, Ring, Sending};
pub use error::{NativeError, Wait};
pub use events::{outside, Event, Events, Outside};
use floors::{reserve, reserve_to_run};
pub use io::{RangeRead, Source};
use measure::{finish_run, Waited};
pub use measure::{NativeRun, SinkOutput, TaskRun};
use memory::Pool;
pub use memory::{room_to_grow, Memory};
pub use run::{Asked, BadTransition, Life, State};
pub use single::Order;
use spill::Spill;
use table::Waits;
use task::{Program, Slot, Unopened};
pub use threads::{Threads, IO_PLACES};
use wiring::{wire, TaskPorts};

/// Which executor runs a graph (decision 2): this thread, in an order, or a pool of workers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Executor {
    Single(Order),
    Threads(Threads),
}

impl Executor {
    /// How many tasks it runs at once.
    pub fn workers(self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Threads(threads) => threads.workers.max(1),
        }
    }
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

/// Run `exec`'s graph on `executor` within `budget` bytes of engine memory. `sources[i]`
/// answers reads of source `i`, and each sink, a task with no outgoing edge, writes its output
/// to `sink(its task id)` as the output comes. A graph whose floors exceed `budget` opens
/// nothing ([`NativeError::OverBudget`]).
pub fn run_native<W: Write + Send>(
    exec: &ExecutionPlan,
    sources: &[Source<'_>],
    executor: impl Into<Executor>,
    budget: u64,
    mut sink: impl FnMut(u32) -> W,
) -> Result<NativeRun<W>, NativeError> {
    let never = AtomicBool::new(false);
    run_until_stopped(exec, sources, executor, budget, &never, |task| {
        Ok(sink(task))
    })
}

/// [`run_native`] until `stop` is set, from any thread: the run then fails with
/// [`NativeError::Cancelled`] as soon as a running task ends its pass. A `sink` that fails is the
/// run's failure ([`NativeError::Sink`]), and nothing runs. So is a [`WcolError`] in the
/// [`std::io::Error`] of what it gave.
pub fn run_until_stopped<W: Write + Send>(
    exec: &ExecutionPlan,
    sources: &[Source<'_>],
    executor: impl Into<Executor>,
    budget: u64,
    stop: &AtomicBool,
    sink: impl FnMut(u32) -> WcolResult<W>,
) -> Result<NativeRun<W>, NativeError> {
    match executor.into() {
        Executor::Single(order) => {
            let prepared = prepare(exec, sources, budget, order, sink)?;
            let (tasks, memory) = single::run(prepared, sources, stop)?;
            finish_run(tasks, Waited::default(), memory)
        }
        Executor::Threads(threads) => {
            let prepared = prepare(exec, sources, budget, threads, sink)?;
            run_prepared(prepared, sources, None, stop)
        }
    }
}

/// Run `prepared` on its threads, its crossing edges' events coming from `outside`:
/// what it measured, once every task has ended.
pub fn run_threads<W: Write + Send>(
    prepared: Prepared<W, Threads>,
    sources: &[Source<'_>],
    outside: Option<Outside>,
) -> Result<NativeRun<W>, NativeError> {
    run_prepared(prepared, sources, outside, &AtomicBool::new(false))
}

fn run_prepared<W: Write + Send>(
    prepared: Prepared<W, Threads>,
    sources: &[Source<'_>],
    outside: Option<Outside>,
    stop: &AtomicBool,
) -> Result<NativeRun<W>, NativeError> {
    let (tasks, waited, memory) = threads::run(prepared, sources, outside, stop)?;
    finish_run(tasks, waited, memory)
}

/// `exec`'s tasks' floors, or the room its scans take turns in, and the host's own structures,
/// summed, if within `budget`: what the host reserves before it opens any task on `executor`
/// (`docs/native-host.md` section 6), its I/O queue's places included. Each floor counts its
/// task's slots, so an edge, its producer's output slot and its consumer's input slot, is not
/// counted again. A merge's floor counts all the room its groups need sorted under a limit: a
/// graph over `budget` for that alone still runs, but groups past what it has left may then be
/// refused room ([`reserve_to_run`]).
pub fn check_budget(
    exec: &ExecutionPlan,
    executor: impl Into<Executor>,
    budget: u64,
) -> Result<u64, NativeError> {
    let pool = reserved(exec, executor.into(), budget, reserve)?;
    Ok(pool.memory().floors + pool.memory().host)
}

/// Whether `exec` runs within `budget` on `executor`, though its floors be over it
/// ([`check_budget`]).
pub fn runs_within(exec: &ExecutionPlan, executor: impl Into<Executor>, budget: u64) -> bool {
    reserved(exec, executor.into(), budget, reserve_to_run).is_ok()
}

/// What `reserve` leaves of `budget` for `exec`'s tasks.
fn reserved(
    exec: &ExecutionPlan,
    executor: Executor,
    budget: u64,
    reserve: impl Fn(
        &[ExecutionTask],
        &[TaskPorts],
        usize,
        Executor,
        u64,
    ) -> Result<(Vec<Program>, Pool), NativeError>,
) -> Result<Pool, NativeError> {
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let wires = wiring.wires.len();
    let (_, pool) = reserve(tasks, &wiring.tasks, wires, executor, budget)?;
    Ok(pool)
}

/// The tasks to run, none open yet, with their scans' claim queues and the pool left once
/// the host's structures and every task's floor are reserved, and the executor `E`, an [`Order`]
/// or [`Threads`], that they are reserved for and run on.
pub struct Prepared<W, E> {
    tasks: Vec<Slot<W>>,
    waits: Option<Waits>,
    claims: Claims,
    pool: Pool,
    executor: E,
}

/// Which end of a crossing edge is in this process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Here {
    Producer,
    Consumer,
}

/// Reserve the host's structures, `executor`'s I/O submission queue among them, and every task's
/// floor from `budget` ([`reserve_to_run`]), so a graph refused opens nothing, then make each
/// task, its ports the size of its edges and a sink with its writer, and give each edge's ends
/// to its tasks. A task opens on the thread that first runs it ([`task::Unopened::session`]).
fn prepare<W: Write, E: Copy + Into<Executor>>(
    exec: &ExecutionPlan,
    sources: &[Source<'_>],
    budget: u64,
    executor: E,
    sink: impl FnMut(u32) -> WcolResult<W>,
) -> Result<Prepared<W, E>, NativeError> {
    let ExecutionPlan::Graph(graph) = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let ExecutionGraph { tasks, edges, .. } = graph;
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let reserve = |tasks: &[ExecutionTask]| {
        let (ports, edges) = (&wiring.tasks, wiring.wires.len());
        reserve_to_run(tasks, ports, edges, executor.into(), budget)
    };
    // A graph with no room for the keys runs without them: their bits, a 32nd of the budget at
    // most, are allocated before they are reserved, and then given back.
    let waiting = graph.sent_keys.as_ref().and_then(|keys| {
        let (tasks, told) = keys.told(tasks)?;
        Some((reserve(&tasks).ok()?, Waits::of(keys), told))
    });
    let (reserved, waiting) = match waiting {
        Some((reserved, waits, told)) => (reserved, Some((waits, told))),
        None => (reserve(tasks)?, None),
    };
    let mut ends: Vec<Ends> = tasks.iter().map(|_| Ends::default()).collect();
    for wire in &wiring.wires {
        let (out, into) = edge::edge(wire.from, wire.output, wire.to, wire.input);
        ends[wire.to].ins.push(into);
        ends[wire.from].outs.push(out);
    }
    let wired = wiring.tasks.into_iter().zip(ends);
    let mut prepared = assemble(tasks, reserved, wired, sources, executor, sink)?;
    if let Some((waits, told)) = waiting {
        for slot in &mut prepared.tasks[waits.tasks.clone()] {
            if let Slot::Unopened { task, .. } = slot {
                task.told = Some(told.clone());
            }
        }
        prepared.waits = Some(waits);
    }
    Ok(prepared)
}

/// The ends of its edges that a task holds.
#[derive(Default)]
struct Ends {
    outs: Vec<Out>,
    ins: Vec<In>,
}

/// `tasks`, none open yet, to run on `executor`: each with what [`reserve_to_run`] and `wired`
/// have for it, in the graph's order, and a sink with its writer. The one place that joins the
/// lists made of a graph's tasks, so that a task has one index in the executor's table, the pool
/// and the edges.
fn assemble<W: Write, E>(
    tasks: &[ExecutionTask],
    (programs, pool): (Vec<Program>, Pool),
    wired: impl Iterator<Item = (TaskPorts, Ends)>,
    sources: &[Source<'_>],
    executor: E,
    mut sink: impl FnMut(u32) -> WcolResult<W>,
) -> Result<Prepared<W, E>, NativeError> {
    // Of its exact size, which collecting `Result`s would not give it. The executor keeps the list
    // for the whole run, and with 8 places for Q16's 6 tasks mimalloc freed and took back more
    // pages, for 1% more instructions on arm64.
    let mut slots = Vec::with_capacity(tasks.len());
    for ((task, program), (ports, ends)) in tasks.iter().zip(programs).zip(wired) {
        let task = Unopened {
            id: task.id,
            program,
            sink: (ports.sink.then(|| sink(task.id)).transpose()).map_err(NativeError::Sink)?,
            ports,
            outs: Outs::new(ends.outs),
            ins: ends.ins,
            spill: Spill::default(),
            table: held_table(task, sources)?,
            told: None,
        };
        slots.push(Slot::Unopened { task, queued: true });
    }
    Ok(Prepared {
        tasks: slots,
        waits: None,
        claims: Claims::new(tasks),
        pool,
        executor,
    })
}

/// The table in memory that `task` scans, if its program is of one.
fn held_table(
    task: &ExecutionTask,
    sources: &[Source<'_>],
) -> Result<Option<Arc<dyn HeldTable>>, NativeError> {
    let TaskProgram::Scan(scan) = &task.program else {
        return Ok(None);
    };
    let input = &scan.source.input;
    let ScanInput::Held(_) = input else {
        return Ok(None);
    };
    let source = input.source().and_then(|at| sources.get(usize::from(at)));
    match source {
        Some(Source::Held(table)) => Ok(Some(Arc::clone(table))),
        _ => Err(NativeError::Graph(format!(
            "task {} scans a table in memory that the run lacks",
            task.id
        ))),
    }
}

/// A task alone in this process, each of its edges crossing to another: the container reducer
/// (`wcol-reducer-server`), whose scans and finaliser run elsewhere. It runs on the threaded
/// executor as a graph does ([`run_threads`]), its transport waking it from
/// outside ([`outside`]) as it moves each edge's far half.
pub struct Alone {
    pub prepared: Prepared<std::io::Sink, Threads>,
    /// Each input port's far half, by port: the transport publishes what the port's producer
    /// sends into the buffers it gives back.
    pub inputs: Vec<Receiving>,
    /// Each output port's far half, by port: the transport sends what the task publishes, and
    /// gives each buffer back.
    pub outputs: Vec<Sending>,
}

/// The ports of a task [`alone`], each an edge to another process.
#[derive(Clone, Copy, Debug)]
pub struct Crossing {
    pub inputs: u32,
    pub outputs: u32,
}

/// Task `program`, as [`TaskProgram::encode`] encodes it, alone with `crossing`'s input and
/// output ports, each an edge to another process whose transport `ring` gives a
/// doorbell, by the end here and its port: reserved from `budget` as [`prepare`] reserves a
/// graph's tasks. What reaches an input comes cut, however its producer framed it, and the task
/// carries the frames cut.
pub fn alone(
    program: &[u8],
    Crossing { inputs, outputs }: Crossing,
    budget: u64,
    threads: Threads,
    mut ring: impl FnMut(Here, u32) -> Ring,
) -> Result<Alone, NativeError> {
    let graph = |error: String| NativeError::Graph(error);
    let task = ExecutionTask {
        id: 0,
        slot: SlotId::Node(0),
        program: decode_task_program(program).map_err(|err| graph(err.to_string()))?,
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    };
    let tasks = std::slice::from_ref(&task);
    let ports = TaskPorts::new(inputs, outputs, 0);
    let edges = (inputs + outputs) as usize;
    let reserved = reserve_to_run(tasks, &[ports], edges, threads.into(), budget)?;
    let (far_inputs, ins) = (0..inputs)
        .map(|port| edge::receiving(port, ring(Here::Consumer, port)))
        .unzip();
    let (outs, far_outputs) = (0..outputs)
        .map(|port| edge::sending(port, ring(Here::Producer, port)))
        .unzip();
    let wired = std::iter::once((ports, Ends { outs, ins }));
    let prepared = assemble(tasks, reserved, wired, &[], threads, |_| {
        Err("a task alone has an output edge".into())
    })?;
    Ok(Alone {
        prepared,
        inputs: far_inputs,
        outputs: far_outputs,
    })
}

#[cfg(test)]
mod tests;
