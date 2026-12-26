//! What a run measured: each task's own counts while it runs ([`Measured`]), what is kept of
//! a task once it ends ([`Ended`]), and the run's result, summed from its tasks' ends
//! ([`NativeRun`], [`finish_run`]).

use std::time::Duration;

use wcol_exec::stream_pool::PipelineStats;

use super::memory::Memory;
use super::NativeError;
use crate::alloc_track;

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

/// Time threads waited: for a task to run, and for the scheduler's lock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Waited {
    pub(super) idle: Duration,
    pub(super) lock: Duration,
}

/// What a task measured, kept past its end.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Measured {
    pub(super) open_time: Duration,
    pub(super) step_time: Duration,
    pub(super) edge_time: Duration,
    /// Buffers its input ports took.
    pub(super) edge_moves: u64,
    /// Bytes of those buffers.
    pub(super) input_bytes: u64,
    /// Bytes of the buffers its output ports published.
    pub(super) output_bytes: u64,
    /// Time its spill puts and reads were out, until done.
    pub(super) spill_wait: Duration,
    /// Heap this session added when it opened.
    pub(super) open_bytes: u64,
    /// What the session's own calls have allocated less what they freed, and the most that
    /// reached: counted only while the counting allocator counts.
    pub(super) heap: isize,
    heap_peak: u64,
}

impl Measured {
    /// Make one of the session's own calls, counting what it allocates and frees, on this
    /// thread, as the task's heap. A run not counted reads no counter.
    pub(super) fn heap<T>(&mut self, call: impl FnOnce() -> T) -> T {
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
pub(super) struct Ended<W> {
    pub(super) id: u32,
    pub(super) measured: Measured,
    /// The most it held of the budget, as the pool said when the task ended: set at the run's
    /// end, from its slot.
    pub(super) held: u64,
    pub(super) pipeline: PipelineStats,
    pub(super) spilled_bytes: u64,
    pub(super) sink: Option<W>,
}

/// What the run measured, from its tasks' ends in plan order, and each sink's writer: an error
/// if, counted, a task's heap passed what it held of the budget.
pub(super) fn finish_run<W>(
    tasks: Vec<Ended<W>>,
    waited: Waited,
    memory: Memory,
) -> Result<NativeRun<W>, NativeError> {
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
