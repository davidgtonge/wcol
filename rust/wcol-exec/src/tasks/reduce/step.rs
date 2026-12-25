//! The reducer task's step: the reducer's own events and actions (`wcol_aggregate::step`) as
//! what the task needs of its host, in the shape the scan's and the join's steps have.

use wcol_aggregate::frame::Origin;
use wcol_aggregate::{input_lend, input_reclaim, Action, Event, OutputFrame};
use wcol_data::error::WcolResult;
use wcol_parquet::clock::{since, tick};

use super::{failure, ReduceTask};
use crate::transport::spill::GrowPlan;

/// What the task needs of its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReduceAction {
    /// The task did work and can do more.
    Progress,
    /// The next bytes, or end, of any input port ([`ReduceTask::lend`], [`ReduceTask::end`]):
    /// every open stream waits, and has read every whole frame in the buffer it was lent
    /// ([`ReduceTask::reclaim`]).
    Input,
    /// Its next frame waits for room where its frames go.
    Output,
    /// Nothing can be done until the host runs its spill's operation
    /// ([`ReduceTask::complete_spill`]).
    Host,
    /// Its last frame has gone.
    Finished,
}

impl ReduceTask {
    /// Make one step of the reducer. A frame it sends is offered to `output`, which says
    /// whether it took it, encoded where it goes or its groups read where they lie.
    pub(crate) fn step(
        &mut self,
        output: impl FnOnce(&mut OutputFrame) -> WcolResult<bool>,
    ) -> WcolResult<ReduceAction> {
        if self.finished {
            return Ok(ReduceAction::Finished);
        }
        if self.spill.op_code() != 0 {
            return Ok(ReduceAction::Host);
        }
        let event = std::mem::replace(&mut self.next, Event::Poll);
        match wcol_aggregate::step(&mut self.reducer, event) {
            Action::NeedInput => return Ok(ReduceAction::Input),
            Action::Output { op, mut frame } => {
                let started = tick();
                let took = output(&mut frame);
                self.output_ns += since(started);
                if !took? {
                    return Ok(ReduceAction::Output);
                }
                self.next = Event::Done(op);
            }
            Action::Write { op, run, bytes } => {
                self.waiting = Some(op);
                self.moved += self.spill.write(run, &bytes[self.moved..])?;
                if self.moved == bytes.len() {
                    self.moved = 0;
                    self.next = Event::Done(op);
                }
            }
            Action::Seal { op, run } => {
                self.waiting = Some(op);
                self.spill.seal(run)?;
            }
            Action::Read {
                op,
                run,
                offset,
                until,
                buf,
            } => {
                self.waiting = Some(op);
                self.spill.read(run, offset, buf.len(), until)?;
            }
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => {
                self.waiting = Some(op);
                self.spill.grow(GrowPlan {
                    extra_bytes: extra_bytes as u64,
                    temporary_bytes: temporary_bytes as u64,
                    or_spill_rows: false,
                });
            }
            Action::Finished => {
                self.finished = true;
                return Ok(ReduceAction::Finished);
            }
            Action::Failed(e) => return Err(failure(e)),
        }
        Ok(ReduceAction::Progress)
    }

    /// Input `port`'s lent buffer back, once the reducer has read every whole frame in it.
    pub(crate) fn reclaim(&mut self, port: usize) -> Option<Box<[u8]>> {
        input_reclaim(&mut self.reducer, port)
    }

    /// Lend input `port`'s stream its next `len` bytes, from `origin`, at the start of `buf`:
    /// the reducer reads their frames where they lie.
    pub(crate) fn lend(
        &mut self,
        port: usize,
        buf: Box<[u8]>,
        len: usize,
        origin: Origin,
    ) -> WcolResult<()> {
        input_lend(&mut self.reducer, port, buf, len, origin).map_err(failure)
    }

    /// Input `port`'s stream has ended.
    pub(crate) fn end(&mut self, port: usize) {
        self.next = Event::InputEnded { stream: port };
    }

    /// Input `port`'s producer never opened its stream: it sent this reducer nothing.
    pub(crate) fn absent(&mut self, port: usize) {
        self.next = Event::InputAbsent { stream: port };
    }
}
