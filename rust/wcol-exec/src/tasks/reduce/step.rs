//! The reducer task's step: the reducer's own events and actions (`wcol_aggregate::step`) as
//! what the task needs of its host, in the shape the scan's and the join's steps have.

use wcol_aggregate::frame::Origin;
use wcol_aggregate::{input_lend, input_reclaim, Action, Event, OutputFrame};
use wcol_data::error::WcolResult;
use wcol_parquet::clock::{since, tick};

use super::{failure, At, ReduceTask};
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
    #[inline]
    pub(crate) fn step(
        &mut self,
        output: impl FnOnce(&mut OutputFrame) -> WcolResult<bool>,
    ) -> WcolResult<ReduceAction> {
        let (event, moved) = match self.at {
            At::Finished => return Ok(ReduceAction::Finished),
            At::Waiting(_) => return Ok(ReduceAction::Host),
            At::Writing { .. } if self.spill.waits() => return Ok(ReduceAction::Host),
            At::Writing { moved, .. } => (Event::Poll, moved),
            At::Tell(event) => (event, 0),
        };
        self.at = At::Tell(Event::Poll);
        match wcol_aggregate::step(&mut self.reducer, event) {
            Action::NeedInput => return Ok(ReduceAction::Input),
            Action::Output { op, mut frame } => {
                let started = tick();
                let took = output(&mut frame);
                self.output_ns += since(started);
                if !took? {
                    return Ok(ReduceAction::Output);
                }
                self.at = At::Tell(Event::Done(op));
            }
            Action::Write { op, run, bytes } => {
                let moved = moved + self.spill.write(run, &bytes[moved..])?;
                self.at = match moved == bytes.len() {
                    true => At::Tell(Event::Done(op)),
                    false => At::Writing { op, moved },
                };
            }
            Action::Seal { op, run } => {
                self.spill.seal(run)?;
                self.at = At::Waiting(op);
            }
            Action::Read {
                op,
                run,
                offset,
                until,
                buf,
            } => {
                self.spill.read(run, offset, buf.len(), until)?;
                self.at = At::Waiting(op);
            }
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => {
                self.at = At::Waiting(op);
                self.spill.grow(GrowPlan {
                    extra_bytes: extra_bytes as u64,
                    temporary_bytes: temporary_bytes as u64,
                    or_spill_rows: false,
                });
            }
            Action::Finished => self.at = At::Finished,
            Action::Failed(e) => return Err(failure(e)),
        }
        Ok(ReduceAction::Progress)
    }

    /// Input `port`'s lent buffer back, once the reducer has read every whole frame in it.
    #[inline]
    pub(crate) fn reclaim(&mut self, port: usize) -> Option<Box<[u8]>> {
        input_reclaim(&mut self.reducer, port)
    }

    /// Lend input `port`'s stream its next `len` bytes, from `origin`, at the start of `buf`:
    /// the reducer reads their frames where they lie.
    #[inline]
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
    #[inline]
    pub(crate) fn end(&mut self, port: usize) {
        self.at = At::Tell(Event::InputEnded { stream: port });
    }

    /// Input `port`'s producer never opened its stream: it sent this reducer nothing.
    #[inline]
    pub(crate) fn absent(&mut self, port: usize) {
        self.at = At::Tell(Event::InputAbsent { stream: port });
    }
}
