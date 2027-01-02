//! One task of a run, on whichever executor runs it (`docs/native-host.md`, sections 2 and 8):
//! its slot in the executor's table ([`Slot`]), opening its session ([`Unopened`]), and running
//! it until it blocks ([`Task::run_until_blocked`]), which asks the executor only for what
//! differs between executors ([`Host`]).

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Instant;

use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::stream_pool::{
    StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_exec::tasks::join::JoinProgram;
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_exec::tasks::scan::program::told::Told;
use wcol_exec::tasks::scan::program::ScanProgram;
use wcol_exec::transport::spill::{GrowPlan, HostAnswer, HostOp, RunOutcome};

use super::edge::{In, Outs, Port, Sent};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::execution_graph::TaskProgram;

use super::error::task_error;
use super::io::{Completion, Io, Read};
use super::measure::{Ended, Measured};
use super::memory::{Freed, Room};
use super::run::{Asked, BadTransition, Life, Ran};
use super::spill::{Grown, Spill, SpillOp};
use super::wiring::{Sizes, TaskPorts};
use super::{NativeError, Wait};
use crate::alloc_track;
use crate::file_at::storage_failed;

/// What the host does with a read a task offers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadStep {
    /// The scans' claim queue answers it at once.
    Claim,
    /// The I/O pool reads the source of this index, into a place reserved first.
    Source(usize),
}

/// What the host does with a read of `source`.
fn read_step(source: u16) -> ReadStep {
    match source {
        CLAIM_SOURCE => ReadStep::Claim,
        source => ReadStep::Source(source.into()),
    }
}

/// Workers' work per step.
const STEP_WORK: u32 = 100;

/// A task in an executor's table. The table is allocated once and its slots are replaced in
/// place, so a slot as large as its largest variant costs nothing per move, where boxing one
/// would allocate per task.
pub(super) type Slot<W> = Life<Unopened<W>, Task<W>, Ended<W>>;

/// An executor's table of them.
pub(super) type Table<W> = super::table::Table<Unopened<W>, Task<W>, Ended<W>>;

/// Every task's end, in plan order: the run's end, when no task is left unfinished.
pub(super) fn ended<W>(slots: Vec<Slot<W>>) -> Result<Vec<Ended<W>>, NativeError> {
    slots
        .into_iter()
        .map(|slot| match slot {
            Slot::Ended(end) => Ok(end),
            Slot::Unopened { .. } | Slot::Parked { .. } | Slot::Running { .. } | Slot::Ending => {
                Err(NativeError::Scheduler(slot.bad(Asked::HaveEnded)))
            }
        })
        .collect()
}

/// One task: its session and edge ends, which only the thread running it touches, and what it
/// has measured.
pub(super) struct Task<W> {
    pub(super) id: u32,
    pub(super) session: StreamPoolSession,
    pub(super) ports: TaskPorts,
    pub(super) outs: Outs,
    pub(super) ins: Vec<In>,
    pub(super) spill: Spill,
    /// Where a sink writes its output.
    pub(super) sink: Option<W>,
    pub(super) measured: Measured,
}

/// What a task's run needs from the executor running it. The run itself, its session's steps
/// and its edges' moves, is the same on every executor (decision 2).
pub(super) trait Host {
    /// Completions that have come for task `at`, oldest first.
    fn completions(&mut self, at: usize) -> VecDeque<Completion>;
    /// An event for each task of `tasks`, whose edges moved. Spurious wakes are fine.
    fn wake(&mut self, tasks: &[usize]);
    /// The next unit for scan `task`, `None` when its group has none left.
    fn claim(&mut self, task: u32) -> WcolResult<Option<u32>>;
    /// A task's pass made progress.
    fn progressed(&mut self);
    /// Submit I/O of task `at`, a read or a spill op, into the I/O submission queue. The op is
    /// taken only once it has a place there (§5), so `make`, which takes it, is called only then.
    /// One it fails to make is done, as [`Completion::Failed`].
    fn submit(&mut self, at: usize, make: impl FnOnce() -> WcolResult<Io>) -> Submitted;
    /// Ask the pool for task `at`'s growth: its answer, granted or refused, or `None` for one
    /// that waits until memory comes back, and lands for the task then.
    fn grow(&mut self, at: usize, plan: GrowPlan) -> Option<Completion>;
    /// Task `at` has grown: its growth's temporary bytes go back to the pool.
    fn grown(&mut self, at: usize, grown: Grown) -> Result<(), BadTransition>;
    /// The run is over, or its caller wants no answer: the task stops.
    fn cancelled(&self) -> bool;
}

/// What became of I/O a task would submit.
pub(super) enum Submitted {
    /// Nothing: no place is free, and the task waits for one.
    NoPlace,
    /// It is out, and lands for the task later.
    Out,
    /// It was done at once.
    Done(Completion),
}

/// A task before its session opens: its program, its ports, and the ends of its edges, which
/// exist before it does (`edge.rs`).
pub(super) struct Unopened<W> {
    pub(super) id: u32,
    pub(super) program: Program,
    pub(super) ports: TaskPorts,
    pub(super) outs: Outs,
    pub(super) ins: Vec<In>,
    pub(super) spill: Spill,
    pub(super) sink: Option<W>,
    /// The table in memory that it scans, if it does.
    pub(super) table: Option<Arc<dyn HeldTable>>,
    /// What other scans tell it of, if it is one that waits for them: its last predicate tests for
    /// none until it opens.
    pub(super) told: Option<Told>,
}

/// What a task's session opens by.
pub(super) enum Program {
    Encoded(Vec<u8>),
    /// A scan's as planned, which shares the sets its filter tests for, and the tables it looks rows
    /// up in, with the other scans'.
    Scan(Box<ScanProgram>),
    /// A join's as planned, which shares such tables too.
    Join(Box<JoinProgram>),
}

impl Program {
    pub(super) fn of(program: &TaskProgram) -> Self {
        match program {
            TaskProgram::Scan(scan) => Self::Scan(Box::new(scan.clone())),
            TaskProgram::Join(join) => Self::Join(Box::new(join.clone())),
            program => Self::Encoded(program.encode()),
        }
    }

    /// What it holds itself, and not what it shares.
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Encoded(program) => program.capacity(),
            Self::Scan(program) => size_of::<ScanProgram>() + program.heap_bytes(),
            Self::Join(program) => size_of::<JoinProgram>() + program.heap_bytes(),
        }
    }
}

impl<W> Unopened<W> {
    /// Open the task's session, on the thread that first runs it, and what opening measured:
    /// tasks open in parallel, and a worker starts on its first task as soon as that one is
    /// open. Its floor is reserved, in `room`: where that is memory other tasks freed, the OS has
    /// it back first, with no lock held.
    pub(super) fn session(
        &mut self,
        room: Room,
    ) -> Result<(StreamPoolSession, Measured), NativeError> {
        match room {
            Room::Freed => alloc_track::give_back_freed(),
            Room::Reserved => {}
        }
        // All have been told of by now. They are the host's, as every set is, and no task's own.
        if let (Some(told), Program::Scan(program)) = (&self.told, &mut self.program) {
            program.filter.pop();
            program.filter.push(told.test(told.integers.all()));
        }
        let opening = Instant::now();
        let mut measured = Measured::default();
        let session = measured
            .heap(|| {
                let Sizes {
                    ports,
                    budget_share,
                    run_parts,
                } = self.ports.sizes;
                match &self.program {
                    Program::Scan(program) => {
                        StreamPoolSession::open_scan(program, ports, self.table.clone())
                    }
                    Program::Join(program) => {
                        StreamPoolSession::open_join(program, ports, run_parts)
                    }
                    Program::Encoded(program) => {
                        StreamPoolSession::open_graph(program, ports, budget_share, run_parts)
                    }
                }
            })
            .map_err(|error| NativeError::Open {
                task: self.id,
                error,
            })?;
        measured.open_time = opening.elapsed();
        measured.open_bytes = measured.heap.max(0) as u64;
        Ok((session, measured))
    }

    /// The task, with its session open.
    pub(super) fn opened(self, (session, measured): (StreamPoolSession, Measured)) -> Task<W> {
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
    pub(super) fn tier(&self) -> u32 {
        match self {
            Slot::Unopened { task, .. } => task.ports.tier,
            Slot::Parked { task, .. } => task.ports.tier,
            Slot::Running { .. } | Slot::Ending | Slot::Ended(_) => u32::MAX,
        }
    }
}

/// What each parked task waits on, in plan order: what a stalled run fails with.
pub(super) fn waiting<W: Write>(slots: &[Slot<W>]) -> Vec<(u32, Wait)> {
    slots
        .iter()
        .filter_map(|slot| match slot {
            Slot::Parked { task, .. } => Some((task.id, task.wait())),
            Slot::Unopened {
                task,
                queued: false,
            } => Some((task.id, Wait::Room)),
            // Ready, running or ended, it waits on nothing.
            Slot::Unopened { queued: true, .. }
            | Slot::Running { .. }
            | Slot::Ending
            | Slot::Ended(_) => None,
        })
        .collect()
}

/// How the run fails where the sink of task `id` did with `err`: with the sink's own error if it
/// holds one, and else as storage that failed.
fn sink_failed(id: u32, err: io::Error) -> NativeError {
    match err.downcast::<WcolError>() {
        Ok(own) => NativeError::Sink(own),
        Err(err) => task_error(id, storage_failed("sink", err)),
    }
}

impl<W: Write> Task<W> {
    /// End the finished task: keep what it measured and its sink's writer, flushed, and free
    /// the rest now. Its spill ops are completed and the ends of its edges sent, but reads may
    /// still be out: a scan that has the rows its limit takes ends with those it made ahead in
    /// flight. Each one's buffer is freed where it lands, not here, and no budget counts it: the
    /// run holds each ended scan's read window, at most sixty-four reads in all, until they land.
    /// What is kept comes once the pool, told that the rest is free, has said the most the task held
    /// of the budget.
    pub(super) fn end(self) -> Result<(Freed, impl FnOnce(u64) -> Ended<W>), NativeError> {
        let Task {
            id,
            session,
            spill,
            sink,
            measured,
            ..
        } = self;
        let pipeline = session.pipeline_stats();
        let freed = Freed::by_dropping(session);
        let sink = match sink {
            Some(mut out) => {
                out.flush().map_err(|err| sink_failed(id, err))?;
                Some(out)
            }
            None => None,
        };
        let spilled_bytes = spill.bytes;
        let end = move |held| Ended {
            id,
            measured,
            held,
            pipeline,
            spilled_bytes,
            sink,
        };
        Ok((freed, end))
    }

    /// Run while the task makes progress and the run goes on. It has finished once every output is
    /// taken and every stream's end sent ([`Self::check_done`]).
    // On its own: inlined in the executor's loop it shares a frame of 9 KiB with every place a task
    // is moved through, and Q13 takes 0.3% more instructions.
    #[inline(never)]
    pub(super) fn run_until_blocked(
        &mut self,
        at: usize,
        host: &mut impl Host,
    ) -> Result<Ran, NativeError> {
        // The clock is read as a pass begins and ends, not at each step: Q13 makes about ninety steps
        // a pass on 500k rows of hits, and six reads at each took 2.6% of its instructions.
        let began = Instant::now();
        let mut wakes = Vec::new();
        let ran = loop {
            let mut progress = self.apply(host.completions(at))?;
            progress |= self.move_edges(&mut wakes)?;
            let step = || self.spill.step(&mut self.session, STEP_WORK);
            let (status, grown) = self.measured.heap(step);
            if status & STEP_FAILED != 0 {
                let error = self.session.error().cloned();
                return Err(task_error(self.id, error.unwrap_or("failed".into())));
            }
            progress |= status & STEP_PROGRESS != 0;
            if let Some(grown) = grown {
                host.grown(at, grown)?;
            }
            progress |= self.take_read(at, host)?;
            progress |= status & STEP_SPILL_EXEC != 0 && self.take_spill(at, host)?;
            progress |= self.move_edges(&mut wakes)?;
            if !wakes.is_empty() {
                host.wake(&wakes);
                wakes.clear();
            }
            if progress {
                host.progressed();
            }
            if status & STEP_FINISHED != 0 {
                self.check_done()?;
                break Ran::Finished;
            }
            if !progress {
                break Ran::Blocked;
            }
            if host.cancelled() {
                break Ran::Stopped;
            }
        };
        self.measured.run_time += began.elapsed();
        Ok(ran)
    }

    /// Apply what has come for the task since its last pass: whether anything had. Most passes find
    /// nothing, and the call alone would cost a query of many passes 0.4% more instructions.
    #[inline]
    fn apply(&mut self, completions: VecDeque<Completion>) -> Result<bool, NativeError> {
        let applied = !completions.is_empty();
        for completion in completions {
            self.complete(completion)?;
        }
        Ok(applied)
    }

    /// An op of the task was taken, which is progress: apply what it came to, if it is `done`.
    fn took(&mut self, done: Option<Completion>) -> Result<bool, NativeError> {
        if let Some(completion) = done {
            self.complete(completion)?;
        }
        Ok(true)
    }

    /// Whether the I/O the task would submit was taken, applied if it is done.
    fn submitted(&mut self, submitted: Submitted) -> Result<bool, NativeError> {
        match submitted {
            Submitted::NoPlace => return Ok(false),
            Submitted::Out => {}
            Submitted::Done(completion) => self.complete(completion)?,
        }
        Ok(true)
    }

    fn complete(&mut self, completion: Completion) -> Result<(), NativeError> {
        let session = &mut self.session;
        let done = match completion {
            Completion::Read { ticket, buf, len } => self
                .measured
                .heap(|| session.read_give_back(ticket, buf, len)),
            Completion::Spilled { block, waited } => {
                self.measured.spill_wait += waited;
                (self.spill.answered(SpillOp::Out, SpillOp::None))
                    .and_then(|()| self.measured.heap(|| session.spill_run_done(block)))
            }
            Completion::Grown(grant) => {
                let answer = HostAnswer::Growth(grant);
                (self.spill.answered(SpillOp::Asked, SpillOp::grown(grant)))
                    .and_then(|()| self.measured.heap(|| session.complete_spill(answer)))
            }
            Completion::Failed(error) => return Err(task_error(self.id, error)),
        };
        done.map_err(|err| task_error(self.id, err))
    }

    /// Move buffers on the task's edge ends, noting each other end that has something new in
    /// `wakes`, and write a sink's output to its writer. Only output ports with news move
    /// ([`StreamPoolSession::changed_output`]): the others have nothing to move.
    fn move_edges(&mut self, wakes: &mut Vec<usize>) -> Result<bool, NativeError> {
        let mut any = false;
        let id = self.id;
        let fail = |error: WcolError| task_error(id, error);
        while let Some(port) = self.session.changed_output() {
            let Some(out) = self.outs.of_port(port) else {
                any |= self.write_sink(port)?;
                continue;
            };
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
        Ok(any)
    }

    /// Write what a sink's `port` holds to its writer: whether there was anything. A port with
    /// neither an edge nor a sink keeps what it holds, and its task waits ([`Self::wait`]).
    fn write_sink(&mut self, port: u32) -> Result<bool, NativeError> {
        let Some(sink) = self.sink.as_mut().filter(|_| port == 0) else {
            return Ok(false);
        };
        let bytes = self.session.output(port);
        if bytes.is_empty() {
            return Ok(false);
        }
        sink.write_all(bytes)
            .map_err(|err| sink_failed(self.id, err))?;
        self.session
            .output_release(port)
            .map_err(|err| task_error(self.id, err))?;
        Ok(true)
    }

    /// Take the read the task offers ([`read_step`]): a claim is answered at once, a source read
    /// submitted into a place reserved first, with the task's own buffer lent to it.
    fn take_read(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        let Some(read) = self.session.read_at() else {
            return Ok(false);
        };
        let fail = |error: WcolError| task_error(self.id, error);
        let source = match read_step(read.source) {
            ReadStep::Claim => {
                self.session.take_read_at();
                let unit = host.claim(self.id).map_err(fail)?;
                let bytes = unit.unwrap_or(NO_UNIT).to_le_bytes().to_vec();
                let session = &mut self.session;
                self.measured
                    .heap(|| session.complete_read_at(read.ticket, bytes))
                    .map_err(|err| task_error(self.id, err))?;
                return Ok(true);
            }
            ReadStep::Source(source) => source,
        };
        let session = &mut self.session;
        let submitted = host.submit(at, || {
            session.take_read_at();
            // Only a page copy reads into no buffer of its own, and none runs natively.
            let into = session.read_lend(read.ticket)?;
            Ok(Io::Read(Read {
                ticket: read.ticket,
                source,
                offset: read.offset,
                len: read.len as usize,
                into: into.ok_or("a read with no buffer of its own to land in")?,
            }))
        });
        self.submitted(submitted)
    }

    /// Take the op the task waits on its host for: a growth is answered from the pool and a commit
    /// at once, and a put or read goes to the I/O pool, into a place reserved first.
    fn take_spill(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        if self.spill.op.pending() {
            return Ok(false);
        }
        let session = &mut self.session;
        let op = match session.host_op() {
            Some(HostOp::Grow(plan)) => {
                self.spill.op = SpillOp::Asked;
                return self.took(host.grow(at, plan));
            }
            // Each part is written once its put completes, and nothing syncs a run that lives
            // only as long as its task.
            Some(HostOp::Commit) => {
                let done = HostAnswer::Run(RunOutcome::Done);
                let answered = self.measured.heap(|| session.complete_spill(done));
                return answered
                    .map(|()| true)
                    .map_err(|err| task_error(self.id, err));
            }
            Some(op @ (HostOp::Put(_) | HostOp::Read(_))) => op,
            None => {
                let why = "a step waits on its host for nothing";
                return Err(task_error(self.id, WcolError::new(ErrorClass::Bug, why)));
            }
        };
        let spill = &mut self.spill;
        let submitted = host.submit(at, || {
            let io = spill.take(session, op)?;
            spill.op = SpillOp::Out;
            let submitted = Instant::now();
            Ok(Io::Spill { io, submitted })
        });
        self.submitted(submitted)
    }

    /// An error, a bug, if the task, whose session has finished, is not: its end would leave
    /// a spill op with no task to answer, or a consumer waiting. A session finishes only once it
    /// has nothing out and all it sends is in its ports, which the same round then moves.
    /// [`Sizes::run_parts`] is part of why: each write is a whole part, so it is done only when
    /// its put is. Given equal parts, a write is done with its bytes still held for a later put:
    /// show this again before that. Reads are the exception: some may be out, and land late
    /// ([`Self::end`]).
    fn check_done(&self) -> Result<(), NativeError> {
        let sunk = self.sink.is_none() || self.session.output_done(0) == 1;
        let sent = self.outs.iter().all(|out| out.sent == Sent::Ended);
        let why = match (self.spill.op, sunk && sent) {
            (SpillOp::None, true) => return Ok(()),
            (SpillOp::None, false) => "finished with output left to send",
            (SpillOp::Out | SpillOp::Asked | SpillOp::Granted, _) => "finished with a spill op out",
        };
        Err(task_error(self.id, WcolError::new(ErrorClass::Bug, why)))
    }

    pub(super) fn wait(&self) -> Wait {
        let filled =
            (0..self.ports.sizes.ports.outputs).any(|port| self.session.output_len(port) > 0);
        if filled || self.outs.iter().any(|out| out.sent == Sent::All) {
            Wait::Output
        } else if self.ins.iter().any(|into| into.state != Port::Closed) {
            Wait::Input
        } else {
            Wait::Nothing
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the claim source is answered by the host itself: every other is a source to read.
    #[test]
    fn a_read_is_a_claim_or_of_a_source() {
        assert_eq!(read_step(CLAIM_SOURCE), ReadStep::Claim);
        assert_eq!(read_step(0), ReadStep::Source(0));
        assert_eq!(
            read_step(CLAIM_SOURCE - 1),
            ReadStep::Source(usize::from(CLAIM_SOURCE) - 1)
        );
    }
}
