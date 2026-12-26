//! One task of a run, on whichever executor runs it (`docs/native-host.md`, sections 2 and 8):
//! its slot in the executor's table ([`Slot`]), opening its session ([`Unopened`]), and running
//! it until it blocks ([`Task::run_until_blocked`]), which asks the executor only for what
//! differs between executors ([`Host`]).

use std::collections::VecDeque;
use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::stream_pool::{
    PoolPorts, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::{
    decode_grow, decode_run_put_open, decode_run_read_open, GrowPlan, HostAnswer, RunOutcome,
    SPILL_OP_GROW, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};

use super::edge::{In, Out};
use wcol_data::error::{WcolError, WcolResult};

use super::error::task_error;
use super::io::{Completion, Io, Read};
use super::measure::{Ended, Measured};
use super::run::{BadTransition, Run};
use super::spill::{Lent, Spill, SpillOp};
use super::wiring::TaskPorts;
use super::{NativeError, Wait, BUDGET_SHARE, RUN_PARTS};
use crate::file_at::storage_failed;

/// What the host does with a spill op a task offers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpillStep {
    /// The pool answers a growth.
    Grow,
    /// A commit is done at once.
    Commit,
    /// The I/O pool runs a put or read, into a place reserved first.
    Run(RunOp),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunOp {
    Put,
    Read,
}

/// What the host does with spill op `op`: `None` for an op it does not know.
fn spill_step(op: u8) -> Option<SpillStep> {
    match op {
        SPILL_OP_GROW => Some(SpillStep::Grow),
        SPILL_OP_RUN_COMMIT => Some(SpillStep::Commit),
        SPILL_OP_RUN_PUT => Some(SpillStep::Run(RunOp::Put)),
        SPILL_OP_RUN_READ => Some(SpillStep::Run(RunOp::Read)),
        _ => None,
    }
}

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
#[expect(clippy::large_enum_variant, reason = "boxing would allocate per task")]
pub(super) enum Slot<W> {
    /// Not run yet: its session opens where it first runs.
    Unopened(Unopened<W>),
    /// Unfinished, and no thread runs it.
    Parked(Task<W>),
    /// A worker runs it.
    Running,
    Ended(Ended<W>),
}

/// Every task's end, in plan order: the run's end, when no task is left unfinished.
pub(super) fn ended<W>(slots: Vec<Slot<W>>) -> Result<Vec<Ended<W>>, NativeError> {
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

/// One task: its session and edge ends, which only the thread running it touches, and what it
/// has measured.
pub(super) struct Task<W> {
    pub(super) id: u32,
    pub(super) session: StreamPoolSession,
    pub(super) ports: TaskPorts,
    pub(super) outs: Vec<Out>,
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
    /// A place in the I/O submission queue for I/O of task `at`, a read or a spill op, taken
    /// before the op is (§5): `false` when none is free, and the task then waits for room.
    fn reserve(&mut self, at: usize) -> bool;
    /// Submit I/O of task `at` into the place [`Host::reserve`] gave it.
    fn submit(&mut self, at: usize, io: Io);
    /// Task `at`'s spill op needs no I/O: complete it.
    fn spilled(&mut self, at: usize);
    /// Grant task `at` its growth from the pool, or refuse it, and complete the op with the
    /// answer: now, or once memory comes back.
    fn grow(&mut self, at: usize, plan: GrowPlan);
    /// Task `at` has grown: its growth's temporary bytes go back to the pool.
    fn grown(&mut self, at: usize);
    /// Another task failed, and the run stops.
    fn cancelled(&self) -> bool;
}

/// A task before its session opens: its program, its ports and their slots, and the ends of
/// its edges, which exist before it does (`edge.rs`).
pub(super) struct Unopened<W> {
    pub(super) id: u32,
    pub(super) program: Vec<u8>,
    pub(super) ports: TaskPorts,
    pub(super) slots: Slots,
    pub(super) outs: Vec<Out>,
    pub(super) ins: Vec<In>,
    pub(super) spill: Spill,
    pub(super) sink: Option<W>,
    pub(super) opening: Opening,
}

/// What a task's session opens with.
pub(super) enum Opening {
    /// Its program alone.
    Program,
    /// Its program, a scan of this table in memory.
    HeldScan(Arc<dyn HeldTable>),
}

impl<W> Unopened<W> {
    /// Open the task's session, on the thread that first runs it, and what opening measured:
    /// tasks open in parallel, and a worker starts on its first task as soon as that one is
    /// open. Every floor was reserved before any task opened ([`prepare`](super::prepare)).
    fn session(&self) -> Result<(StreamPoolSession, Measured), NativeError> {
        let opening = Instant::now();
        let mut measured = Measured::default();
        let session = measured
            .heap(|| {
                let ports = PoolPorts {
                    inputs: self.ports.inputs,
                    outputs: self.ports.outputs,
                    slots: self.slots,
                };
                match &self.opening {
                    Opening::HeldScan(table) => {
                        StreamPoolSession::open_held_scan(&self.program, ports, Arc::clone(table))
                    }
                    Opening::Program => {
                        StreamPoolSession::open_graph(&self.program, ports, BUDGET_SHARE, RUN_PARTS)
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

    /// The task, with its session open, and its edges' producer ends in port order: each port
    /// has one ([`wiring`](super::wiring)).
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
    pub(super) fn tier(&self) -> u32 {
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
    pub(super) fn take_task(&mut self) -> Result<Task<W>, NativeError> {
        let opened = match self {
            Slot::Unopened(unopened) => Some(unopened.session()?),
            Slot::Parked(_) | Slot::Running | Slot::Ended(_) => None,
        };
        match (std::mem::replace(self, Slot::Running), opened) {
            (Slot::Unopened(unopened), Some(opened)) => Ok(unopened.opened(opened)),
            (Slot::Parked(task), None) => Ok(task),
            (taken, _) => {
                let from = match taken {
                    Slot::Ended(_) => Run::Finished,
                    Slot::Unopened(_) | Slot::Parked(_) | Slot::Running => Run::Running,
                };
                *self = taken;
                Err(NativeError::Scheduler(BadTransition {
                    from,
                    to: "start, while another thread holds it or once ended",
                }))
            }
        }
    }
}

/// What each parked task waits on, in plan order: what a stalled run fails with.
pub(super) fn waiting<W: Write>(slots: &[Slot<W>]) -> Vec<(u32, Wait)> {
    slots
        .iter()
        .filter_map(|slot| match slot {
            Slot::Parked(task) => Some((task.id, task.wait())),
            // Queued until it first runs, so never what a stall waits on.
            Slot::Unopened(_) | Slot::Running | Slot::Ended(_) => None,
        })
        .collect()
}

impl<W: Write> Task<W> {
    /// End the finished task: keep what it measured and its sink's writer, flushed, and free
    /// the rest now. Nothing is in flight once a task finishes: its reads are applied, its
    /// spill ops completed, and the ends of its edges sent.
    pub(super) fn end(self) -> Result<Ended<W>, NativeError> {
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
        let sink = match sink {
            Some(mut out) => {
                out.flush()
                    .map_err(|err| task_error(id, storage_failed("sink", err)))?;
                Some(out)
            }
            None => None,
        };
        Ok(Ended {
            id,
            measured,
            held: 0,
            pipeline,
            spilled_bytes: spill.bytes,
            sink,
        })
    }

    /// Run while the task makes progress: whether it finished, every output taken and every
    /// stream's end sent.
    pub(super) fn run_until_blocked(
        &mut self,
        at: usize,
        host: &mut impl Host,
    ) -> Result<bool, NativeError> {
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
            if self.spill.op == SpillOp::Granted {
                self.spill.op = SpillOp::None;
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
            if status & STEP_FINISHED != 0 && !self.spill.op.pending() && self.outputs_done() {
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
                Completion::Spilled { waited } => {
                    self.spill.op = SpillOp::None;
                    self.measured.spill_wait += waited;
                    let done = HostAnswer::Run(RunOutcome::Done);
                    self.measured.heap(|| session.complete_spill(done))
                }
                Completion::Grown(grant) => {
                    self.spill.op = SpillOp::grown(grant);
                    let answer = HostAnswer::Growth(grant);
                    self.measured.heap(|| session.complete_spill(answer))
                }
                Completion::Failed(error) => return Err(task_error(self.id, error)),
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
        let fail = |error: WcolError| task_error(id, error);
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
        let Some(sink) = self.sink.as_mut().filter(|_| port == 0) else {
            return Ok(false);
        };
        let bytes = self.session.output(port);
        if bytes.is_empty() {
            return Ok(false);
        }
        sink.write_all(bytes)
            .map_err(|err| task_error(self.id, storage_failed("sink", err)))?;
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
        // A place first: with none, the read waits, not taken, for room. A reserved place is
        // filled by this read's `submit` and freed by its completion. The only way out between
        // is an error, which fails the run, so no place is left held while the run goes on
        // (stall detection counts them).
        if !host.reserve(at) {
            return Ok(false);
        }
        self.session.take_read_at();
        // Only a page copy reads into no buffer of its own, and none runs natively.
        let into = match self.session.read_lend(read.ticket) {
            Ok(Some(buf)) => buf,
            Ok(None) => return Err(fail("a read with no buffer of its own to land in".into())),
            Err(err) => return Err(task_error(self.id, err)),
        };
        let read = Read {
            ticket: read.ticket,
            source,
            offset: read.offset,
            len: read.len as usize,
            into,
        };
        host.submit(at, Io::Read(read));
        Ok(true)
    }

    /// Take the spill op the task offers: a growth is answered from the pool and a commit at
    /// once, and a put or read goes to the I/O pool, into a place reserved first. A put writes
    /// the task's write where it lies in its own block ([`RUN_PARTS`]), and a read lands in
    /// the task's own block: each lent until the op completes ([`Lent`]).
    fn take_spill(&mut self, at: usize, host: &mut impl Host) -> Result<bool, NativeError> {
        if self.spill.op.pending() {
            return Ok(false);
        }
        let id = self.id;
        let fail = |error: WcolError| task_error(id, error);
        let (session, spill) = (&mut self.session, &mut self.spill);
        let op = session.spill_op();
        let run =
            match spill_step(op).ok_or_else(|| fail(format!("unknown spill op {op}").into()))? {
                SpillStep::Grow => {
                    let plan = decode_grow(session.spill_append_bytes())
                        .map_err(|err| task_error(id, err))?;
                    spill.op = SpillOp::Asked;
                    host.grow(at, plan);
                    return Ok(true);
                }
                // Each part is written once its put completes, and nothing syncs a run that lives
                // only as long as its task.
                SpillStep::Commit => {
                    spill.op = SpillOp::Out;
                    host.spilled(at);
                    return Ok(true);
                }
                SpillStep::Run(run) => run,
            };
        // As for a read, a place first: with none, the op waits, not taken, for room. The
        // place is filled by the op's `submit` below and freed by its completion, the run
        // failing on any error between.
        if !host.reserve(at) {
            return Ok(false);
        }
        let io = match run {
            RunOp::Put => {
                let put = decode_run_put_open(session.spill_append_bytes())
                    .map_err(|err| task_error(id, err))?;
                let body = session.spill_run_upload_body();
                if body.len() as u64 != put.byte_length {
                    let why = format!(
                        "run {} part is {} bytes, not {}",
                        put.object_key,
                        body.len(),
                        put.byte_length
                    );
                    return Err(fail(why.into()));
                }
                let from = Lent::new(body.as_ptr().cast_mut(), body.len()).map_err(fail)?;
                spill.put(&put.object_key, from).map_err(fail)?
            }
            RunOp::Read => {
                let read = decode_run_read_open(session.spill_append_bytes())
                    .map_err(|err| task_error(id, err))?;
                let len = read.length as usize;
                let slot = session
                    .spill_run_read_slot(len)
                    .map_err(|err| task_error(id, err))?;
                let into = Lent::new(slot, len).map_err(fail)?;
                spill
                    .read(&read.object_key, read.offset, into)
                    .map_err(fail)?
            }
        };
        spill.op = SpillOp::Out;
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

    pub(super) fn wait(&self) -> Wait {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A growth and a commit are answered by the host itself, a put and a read go to the I/O
    /// pool, and any other op is unknown.
    #[test]
    fn each_spill_op_has_its_step() {
        assert_eq!(spill_step(SPILL_OP_GROW), Some(SpillStep::Grow));
        assert_eq!(spill_step(SPILL_OP_RUN_COMMIT), Some(SpillStep::Commit));
        assert_eq!(
            spill_step(SPILL_OP_RUN_PUT),
            Some(SpillStep::Run(RunOp::Put))
        );
        assert_eq!(
            spill_step(SPILL_OP_RUN_READ),
            Some(SpillStep::Run(RunOp::Read))
        );
        assert_eq!(spill_step(0), None);
        assert_eq!(spill_step(u8::MAX), None);
    }

    /// A slot that a worker holds says that its task runs, not that it ended.
    #[test]
    fn a_task_taken_while_it_runs_is_said_to_run() {
        let mut slot: Slot<Vec<u8>> = Slot::Running;
        let Err(NativeError::Scheduler(bad)) = slot.take_task() else {
            panic!("a running task was taken again");
        };
        assert_eq!(bad.from, Run::Running);
        assert!(matches!(slot, Slot::Running));
    }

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
