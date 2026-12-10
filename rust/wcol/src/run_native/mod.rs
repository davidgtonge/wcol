//! `run_native`: every task of an execution graph in one process, on one thread, through
//! `StreamPoolSession`, the entry Workers use. It is the single-thread executor of
//! `docs/native-host.md` (decision 2, section 8): the run states of [`run`], one ready queue,
//! and bounded edges, so its memory is the sessions' own.
//!
//! - **A task runs until blocked:** it applies its completions, moves bytes on its edges,
//!   steps, takes any offered read or spill op, and moves bytes again, while any of that made
//!   progress (Workers' idle rule, `runAdvance` in `stream-pool.ts`). Moving after the step
//!   hands a finished stream's end to its consumer; if the consumer's slot is full, the
//!   consumer takes the end itself once it has read the slot.
//! - **A run that cannot go on fails:** when no task is runnable and no I/O is outstanding, but
//!   tasks are unfinished, it is [`NativeError::Stalled`], with what each task waits on.
//! - **Edges move buffers; the host copies no frame byte** (native-host.md §4). An edge has
//!   two buffers of one size, the producer's output slot and the consumer's input slot. Each
//!   goes round Free → Writing → Published → Reading → Free through the pool's four native
//!   calls, both starting with the producer. The stream's end follows its last buffer on the
//!   edge's full queue, so a consumer reads every byte before it sees the end. An edge that
//!   carried no bytes ends absent, as an unopened stream does on Workers.
//! - **Order** is tier priority (scans first), or a seeded random choice that also delays each
//!   read and spill op by a few steps: a simulator of other interleavings.
//! - **Reads** come from `sources`, straight into a scan's read buffer, claims from [`claims`],
//!   and spill runs from memory.
//! - **Time** is measured where it goes: opening the sessions, each task's steps, and the
//!   host's buffer moves on edges (`native_bench`, native-host.md stage 0).

mod claims;
mod run;
mod wiring;

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use crate::alloc_track;
use wcol_data::error::WcolResult;
use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::transport::spill::{
    decode_run_put_open, decode_run_read_open, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT,
    SPILL_OP_RUN_READ,
};
use wcol_exec::transport::stream_pool::{
    PipelineStats, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};

use claims::Claims;
use run::{finish, park, start, wake, Enqueue};
pub use run::{BadTransition, Run};
use wcol_plan::plan::execution_graph::{ExecutionPlan, ExecutionTask};
use wiring::{wire, TaskPorts, Wire, Wiring};

/// Workers' work per step.
const STEP_WORK: u32 = 100;
/// The most steps a seeded run delays a read or spill op.
const MAX_IO_DELAY: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// The runnable task of the earliest tier, then the first in plan order.
    Tiers,
    /// A runnable task chosen at random, with each read and spill op delayed at random.
    Seeded(u64),
}

/// What a task with no outgoing edge wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkOutput {
    pub task: u32,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeRun {
    /// In plan order.
    pub sinks: Vec<SinkOutput>,
    /// Bytes the tasks put in spill runs.
    pub spilled_bytes: u64,
    /// Time opening every task's session: programs decoded, slots and tables allocated.
    pub open_time: Duration,
    /// Time in each task's steps, in plan order.
    pub step_time: Vec<Duration>,
    /// Time the host spent moving buffers on edges.
    pub edge_time: Duration,
    /// Buffers the edges carried from producer to consumer.
    pub edge_moves: u64,
    /// Combiner and reducer traffic, summed across this graph's tasks.
    pub pipeline: PipelineStats,
    /// Live heap each session added at open, in plan order: the tables and slots that
    /// dominate a task's memory. Zero unless `alloc-track-native` is on.
    pub task_open_bytes: Vec<u64>,
    /// Combiner and reducer traffic of each task, in plan order.
    pub task_pipeline: Vec<PipelineStats>,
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
        }
    }
}

impl From<BadTransition> for NativeError {
    fn from(bad: BadTransition) -> Self {
        Self::Scheduler(bad)
    }
}

/// Run `exec`'s graph. `sources[i]` answers reads of source `i`.
pub fn run_native(
    exec: &ExecutionPlan,
    sources: &[&[u8]],
    order: Order,
) -> Result<NativeRun, NativeError> {
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    let wiring = wire(tasks, edges).map_err(NativeError::Graph)?;
    let opening = Instant::now();
    let mut executor = Executor::open(tasks, wiring, sources, order)?;
    let open_time = opening.elapsed();
    executor.run()?;
    Ok(executor.into_run(open_time))
}

struct Task {
    id: u32,
    session: StreamPoolSession,
    ports: TaskPorts,
    run: Run,
    completions: VecDeque<Completion>,
    /// A spill op is served and waits for its completion.
    spilling: bool,
    /// What a sink wrote.
    output: Vec<u8>,
    step_time: Duration,
    /// Live heap this session added when it opened.
    open_bytes: u64,
}

/// An edge's two buffers (native-host.md §4), where its ports do not hold them: published ones
/// on the full queue, in order and with the stream's end behind them, and free ones on the
/// free queue. A buffer is in one place at a time, and the host never copies its bytes.
struct Edge {
    /// Published buffers, then the stream's end: first in, first out, so the end never passes
    /// a buffer. Two buffers and the end at most.
    full: VecDeque<Item>,
    /// Free buffers, while the producer's port holds one.
    free: Vec<Box<[u8]>>,
    /// The host holds the buffer the producer's port, or the consumer's, would: the port has
    /// none.
    producer_empty: bool,
    consumer_empty: bool,
    /// A buffer was published, so the stream ends with `End`, not `Absent`.
    sent: bool,
    /// The stream's end is on the full queue.
    ended: bool,
    /// The consumer has the end.
    closed: bool,
}

enum Item {
    Published(Box<[u8]>, usize),
    End,
    Absent,
}

impl Edge {
    /// An edge whose producer's port holds one buffer, and whose consumer's gave up `free`.
    fn new(free: Box<[u8]>) -> Self {
        Self {
            full: VecDeque::with_capacity(3),
            free: vec![free],
            producer_empty: false,
            consumer_empty: true,
            sent: false,
            ended: false,
            closed: false,
        }
    }
}

enum Completion {
    /// A read of `sources[source][range]`, served when it completes.
    Read {
        ticket: u32,
        source: usize,
        range: std::ops::Range<usize>,
    },
    Claim {
        ticket: u32,
        bytes: Vec<u8>,
    },
    Spill,
}

/// I/O that completes once the clock reaches `due`.
struct Pending {
    due: u64,
    task: usize,
    completion: Completion,
}

enum Pick {
    Tiers,
    Seeded(SplitMix),
}

struct Executor<'a> {
    tasks: Vec<Task>,
    wires: Vec<Wire>,
    edges: Vec<Edge>,
    /// Each task's wires, in and out.
    incident: Vec<Vec<usize>>,
    sources: &'a [&'a [u8]],
    claims: Claims,
    ready: Vec<usize>,
    pending: Vec<Pending>,
    /// Task runs so far.
    clock: u64,
    pick: Pick,
    /// Spill runs by task and run key.
    runs: HashMap<(usize, String), Vec<u8>>,
    spilled_bytes: u64,
    edge_time: Duration,
    edge_moves: u64,
}

impl<'a> Executor<'a> {
    /// Open every task's session, each port the size of its edges.
    fn open(
        plan: &[ExecutionTask],
        wiring: Wiring,
        sources: &'a [&'a [u8]],
        order: Order,
    ) -> Result<Self, NativeError> {
        let mut tasks = Vec::with_capacity(plan.len());
        for ((task, ports), slots) in plan.iter().zip(wiring.tasks).zip(wiring.slots) {
            let live = alloc_track::snapshot().live_bytes;
            let session = StreamPoolSession::open_graph(
                &task.program.encode(),
                ports.inputs,
                ports.outputs,
                slots.input as u32,
                slots.output as u32,
                1,
            )
            .map_err(|err| NativeError::Open {
                task: task.id,
                error: err.to_string(),
            })?;
            let open_bytes = alloc_track::snapshot().live_bytes.saturating_sub(live) as u64;
            tasks.push(Task::new(task.id, session, ports, open_bytes));
        }
        Self::new(tasks, wiring.wires, sources, Claims::new(plan), order)
    }

    /// Run `tasks` over `wires`. Each consumer's input slot starts on its edge's free queue.
    fn new(
        mut tasks: Vec<Task>,
        wires: Vec<Wire>,
        sources: &'a [&'a [u8]],
        claims: Claims,
        order: Order,
    ) -> Result<Self, NativeError> {
        let mut incident = vec![Vec::new(); tasks.len()];
        let mut edges = Vec::with_capacity(wires.len());
        for (at, wire) in wires.iter().enumerate() {
            incident[wire.from].push(at);
            incident[wire.to].push(at);
            let consumer = &mut tasks[wire.to];
            let free = consumer.session.input_take(wire.input).ok_or_else(|| {
                task_error(
                    consumer.id,
                    format!("input port {} has no slot", wire.input),
                )
            })?;
            edges.push(Edge::new(free));
        }
        Ok(Self {
            tasks,
            edges,
            wires,
            incident,
            sources,
            claims,
            ready: Vec::new(),
            pending: Vec::new(),
            clock: 0,
            pick: match order {
                Order::Tiers => Pick::Tiers,
                Order::Seeded(seed) => Pick::Seeded(SplitMix(seed)),
            },
            runs: HashMap::new(),
            spilled_bytes: 0,
            edge_time: Duration::ZERO,
            edge_moves: 0,
        })
    }

    fn run(&mut self) -> Result<(), NativeError> {
        for at in 0..self.tasks.len() {
            self.wake(at);
        }
        loop {
            self.deliver_due();
            let Some(at) = self.next_ready() else {
                if let Some(due) = self.pending.iter().map(|io| io.due).min() {
                    self.clock = due;
                    continue;
                }
                let waiting: Vec<(u32, Wait)> = (0..self.tasks.len())
                    .filter(|at| self.tasks[*at].run != Run::Finished)
                    .map(|at| (self.tasks[at].id, self.wait(at)))
                    .collect();
                if waiting.is_empty() {
                    return Ok(());
                }
                return Err(NativeError::Stalled { waiting });
            };
            self.clock += 1;
            self.tasks[at].run = start(self.tasks[at].run)?;
            loop {
                let finished = self.run_until_blocked(at)?;
                let run = self.tasks[at].run;
                let next = if finished { finish(run)? } else { park(run)? };
                self.tasks[at].run = next;
                if next != Run::Running {
                    break;
                }
            }
        }
    }

    /// Run task `at` while it makes progress: whether it finished, with every output taken.
    fn run_until_blocked(&mut self, at: usize) -> Result<bool, NativeError> {
        loop {
            let mut progress = self.apply_completions(at)?;
            progress |= self.move_edges(at)?;
            let stepped = Instant::now();
            let status = self.tasks[at].session.step(STEP_WORK);
            self.tasks[at].step_time += stepped.elapsed();
            if status & STEP_FAILED != 0 {
                let task = &self.tasks[at];
                return Err(NativeError::Task {
                    task: task.id,
                    error: task.session.error().unwrap_or("failed").to_string(),
                });
            }
            progress |= status & STEP_PROGRESS != 0;
            progress |= self.take_read(at)?;
            if status & STEP_SPILL_EXEC != 0 {
                progress |= self.take_spill(at)?;
            }
            progress |= self.move_edges(at)?;
            if status & STEP_FINISHED != 0 && self.outputs_done(at) {
                return Ok(true);
            }
            if !progress {
                return Ok(false);
            }
        }
    }

    fn wait(&self, at: usize) -> Wait {
        let task = &self.tasks[at];
        let incident = || {
            self.incident[at]
                .iter()
                .map(|wire| (self.wires[*wire], &self.edges[*wire]))
        };
        let filled = (0..task.ports.outputs).any(|port| task.session.output_len(port) > 0);
        if filled || incident().any(|(wire, edge)| wire.from == at && edge.producer_empty) {
            Wait::Output
        } else if incident().any(|(wire, edge)| wire.to == at && !edge.closed) {
            Wait::Input
        } else {
            Wait::Nothing
        }
    }

    fn outputs_done(&self, at: usize) -> bool {
        let task = &self.tasks[at];
        (0..task.ports.outputs).all(|port| task.session.output_done(port) == 1)
    }

    fn wake(&mut self, at: usize) {
        let (run, enqueue) = wake(self.tasks[at].run);
        self.tasks[at].run = run;
        if enqueue == Enqueue::Yes {
            self.ready.push(at);
        }
    }

    fn next_ready(&mut self) -> Option<usize> {
        if self.ready.is_empty() {
            return None;
        }
        let index = match &mut self.pick {
            Pick::Tiers => {
                let tasks = &self.tasks;
                (0..self.ready.len()).min_by_key(|i| {
                    let at = self.ready[*i];
                    (tasks[at].ports.tier, at)
                })?
            }
            Pick::Seeded(rng) => rng.below(self.ready.len() as u64) as usize,
        };
        Some(self.ready.swap_remove(index))
    }

    /// Queue `completion` for task `at`: now, or after a seeded delay.
    fn submit(&mut self, at: usize, completion: Completion) {
        let delay = match &mut self.pick {
            Pick::Tiers => 0,
            Pick::Seeded(rng) => rng.below(MAX_IO_DELAY + 1),
        };
        if delay == 0 {
            self.tasks[at].completions.push_back(completion);
        } else {
            self.pending.push(Pending {
                due: self.clock + delay,
                task: at,
                completion,
            });
        }
    }

    fn deliver_due(&mut self) {
        let clock = self.clock;
        let (due, later): (Vec<Pending>, Vec<Pending>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|io| io.due <= clock);
        self.pending = later;
        for io in due {
            self.tasks[io.task].completions.push_back(io.completion);
            self.wake(io.task);
        }
    }

    fn apply_completions(&mut self, at: usize) -> Result<bool, NativeError> {
        let task = &mut self.tasks[at];
        let mut applied = false;
        while let Some(completion) = task.completions.pop_front() {
            applied = true;
            let done = match completion {
                Completion::Read {
                    ticket,
                    source,
                    range,
                } => read(&mut task.session, ticket, &self.sources[source][range]),
                Completion::Claim { ticket, bytes } => task.session.complete_read_at(ticket, bytes),
                Completion::Spill => {
                    task.spilling = false;
                    task.session.complete_spill(true)
                }
            };
            done.map_err(|err| task_error(task.id, err))?;
        }
        Ok(applied)
    }

    /// Move bytes on every edge of task `at`, and drain a sink's output; wake each other end
    /// that moved.
    fn move_edges(&mut self, at: usize) -> Result<bool, NativeError> {
        let mut moved = false;
        for wire in self.incident[at].clone() {
            if self.move_edge(wire)? {
                moved = true;
                let Wire { from, to, .. } = self.wires[wire];
                self.wake(if from == at { to } else { from });
            }
        }
        let task = &mut self.tasks[at];
        if task.ports.sink {
            let bytes = task.session.output(0);
            if !bytes.is_empty() {
                task.output.extend_from_slice(bytes);
                task.session
                    .output_release(0)
                    .map_err(|err| task_error(task.id, err))?;
                moved = true;
            }
        }
        Ok(moved)
    }

    fn move_edge(&mut self, wire: usize) -> Result<bool, NativeError> {
        let moving = Instant::now();
        let ends = self.wires[wire];
        let (producer, consumer) = pair_mut(&mut self.tasks, ends.from, ends.to);
        let moved = move_edge(ends, &mut self.edges[wire], producer, consumer);
        self.edge_time += moving.elapsed();
        let moved = moved?;
        self.edge_moves += u64::from(moved.carried);
        Ok(moved.any)
    }

    /// Take the read task `at` offers: a claim is answered at once, a source read submitted.
    fn take_read(&mut self, at: usize) -> Result<bool, NativeError> {
        let task = &mut self.tasks[at];
        let (ticket, source, offset, len) = task.session.read_at();
        if len == 0 {
            return Ok(false);
        }
        task.session.take_read_at();
        let id = task.id;
        if source == CLAIM_SOURCE {
            let unit = self
                .claims
                .next(id)
                .map_err(|error| NativeError::Task { task: id, error })?;
            let bytes = unit.unwrap_or(NO_UNIT).to_le_bytes().to_vec();
            self.tasks[at]
                .completions
                .push_back(Completion::Claim { ticket, bytes });
            return Ok(true);
        }
        let (source, range) = (
            source as usize,
            offset as usize..offset as usize + len as usize,
        );
        if self
            .sources
            .get(source)
            .and_then(|file| file.get(range.clone()))
            .is_none()
        {
            return Err(NativeError::Task {
                task: id,
                error: format!("read of source {source} at {offset}+{len} is out of range"),
            });
        }
        self.submit(
            at,
            Completion::Read {
                ticket,
                source,
                range,
            },
        );
        Ok(true)
    }

    /// Serve the spill op task `at` offers from memory, and submit its completion.
    fn take_spill(&mut self, at: usize) -> Result<bool, NativeError> {
        let task = &mut self.tasks[at];
        if task.spilling {
            return Ok(false);
        }
        let id = task.id;
        let fail = |error: String| NativeError::Task { task: id, error };
        let session = &mut task.session;
        match session.spill_op() {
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
                self.spilled_bytes += body.len() as u64;
                self.runs
                    .entry((at, put.object_key))
                    .or_default()
                    .extend_from_slice(body);
            }
            SPILL_OP_RUN_COMMIT => {}
            SPILL_OP_RUN_READ => {
                let read = decode_run_read_open(session.spill_append_bytes()).map_err(fail)?;
                let (offset, len) = (read.offset as usize, read.length as usize);
                let run = self
                    .runs
                    .get(&(at, read.object_key.clone()))
                    .and_then(|run| run.get(offset..offset + len))
                    .ok_or_else(|| {
                        fail(format!(
                            "read of run {} at {offset}+{len} is out of range",
                            read.object_key
                        ))
                    })?;
                let slot = session
                    .spill_run_read_slot(len)
                    .map_err(|err| fail(err.to_string()))?;
                // SAFETY: the session lends `len` writable bytes at `slot` until
                // `complete_spill`.
                unsafe { std::ptr::copy_nonoverlapping(run.as_ptr(), slot, len) };
            }
            op => return Err(fail(format!("unknown spill op {op}"))),
        }
        task.spilling = true;
        self.submit(at, Completion::Spill);
        Ok(true)
    }

    fn into_run(self, open_time: Duration) -> NativeRun {
        let step_time = self.tasks.iter().map(|task| task.step_time).collect();
        let task_open_bytes = self.tasks.iter().map(|task| task.open_bytes).collect();
        let mut pipeline = PipelineStats::default();
        let mut task_pipeline = Vec::with_capacity(self.tasks.len());
        for task in &self.tasks {
            let stats = task.session.pipeline_stats();
            pipeline.absorb(stats);
            task_pipeline.push(stats);
        }
        NativeRun {
            sinks: self
                .tasks
                .into_iter()
                .filter(|task| task.ports.sink)
                .map(|task| SinkOutput {
                    task: task.id,
                    bytes: task.output,
                })
                .collect(),
            spilled_bytes: self.spilled_bytes,
            open_time,
            step_time,
            edge_time: self.edge_time,
            edge_moves: self.edge_moves,
            pipeline,
            task_open_bytes,
            task_pipeline,
        }
    }
}

impl Task {
    fn new(id: u32, session: StreamPoolSession, ports: TaskPorts, open_bytes: u64) -> Self {
        Self {
            id,
            session,
            ports,
            run: Run::Idle,
            completions: VecDeque::new(),
            spilling: false,
            output: Vec::new(),
            step_time: Duration::ZERO,
            open_bytes,
        }
    }
}

/// What one pass over an edge did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Moved {
    /// A buffer or the stream's end changed hands.
    any: bool,
    /// The consumer's port took a published buffer.
    carried: bool,
}

/// Move `wire`'s buffers one step on: a published buffer from the producer's port onto the
/// full queue, and a free one into the port that has none; the stream's end once the producer
/// is done; the consumer's consumed buffer back, and the next published buffer, or the end,
/// into its empty port. The end reaches the consumer only behind every buffer before it.
fn move_edge(
    wire: Wire,
    edge: &mut Edge,
    producer: &mut Task,
    consumer: &mut Task,
) -> Result<Moved, NativeError> {
    let Wire { output, input, .. } = wire;
    let mut moved = Moved::default();
    if let Some((buf, len)) = producer.session.output_take(output) {
        edge.full.push_back(Item::Published(buf, len));
        (edge.sent, edge.producer_empty, moved.any) = (true, true, true);
    }
    if !edge.ended && producer.session.output_done(output) == 1 {
        edge.full
            .push_back(if edge.sent { Item::End } else { Item::Absent });
        (edge.ended, moved.any) = (true, true);
    }
    if !edge.consumer_empty {
        if let Some(buf) = consumer.session.input_take(input) {
            edge.free.push(buf);
            (edge.consumer_empty, moved.any) = (true, true);
        }
    }
    if edge.producer_empty {
        if let Some(buf) = edge.free.pop() {
            producer
                .session
                .output_give(output, buf)
                .map_err(|err| task_error(producer.id, err))?;
            (edge.producer_empty, moved.any) = (false, true);
        }
    }
    if edge.consumer_empty && !edge.closed {
        let session = &mut consumer.session;
        let given = match edge.full.pop_front() {
            None => return Ok(moved),
            Some(Item::Published(buf, len)) => {
                (edge.consumer_empty, moved.carried) = (false, true);
                session.input_give(input, buf, len)
            }
            Some(Item::End) => {
                edge.closed = true;
                session.input_end(input)
            }
            Some(Item::Absent) => {
                edge.closed = true;
                session.input_absent(input)
            }
        };
        given.map_err(|err| task_error(consumer.id, err))?;
        moved.any = true;
    }
    Ok(moved)
}

/// Read `bytes` for read `ticket`: straight into the task's own buffer where it has one, so
/// nothing is copied after the read, else into a buffer the task keeps.
fn read(session: &mut StreamPoolSession, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
    match session.read_buffer(ticket)? {
        Some(room) => {
            if let Some(room) = room.get_mut(..bytes.len()) {
                room.copy_from_slice(bytes);
            }
            // Refuses more bytes than the buffer had room for.
            session.read_filled(ticket, bytes.len())
        }
        None => session.complete_read_at(ticket, bytes.to_vec()),
    }
}

fn task_error(task: u32, err: impl core::fmt::Display) -> NativeError {
    NativeError::Task {
        task,
        error: err.to_string(),
    }
}

/// Two distinct tasks, mutably: `wire` refuses an edge from a task to itself.
fn pair_mut(tasks: &mut [Task], a: usize, b: usize) -> (&mut Task, &mut Task) {
    assert_ne!(a, b, "an edge joins two tasks");
    if a < b {
        let (left, right) = tasks.split_at_mut(b);
        (&mut left[a], &mut right[0])
    } else {
        let (left, right) = tasks.split_at_mut(a);
        (&mut right[0], &mut left[b])
    }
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
