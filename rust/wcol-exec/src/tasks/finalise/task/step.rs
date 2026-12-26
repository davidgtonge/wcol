//! The finaliser task's step: what it needs of its host next, in the shape the scan's, the
//! join's and the reducer's steps have.

use wcol_aggregate::OutputFrame;
use wcol_data::error::{WcolError, WcolResult};

use super::{FinaliseTask, Input, Merge, Streamed};
use crate::tasks::reduce::ReduceAction;
use crate::transport::spill::HostAnswer;

/// What the task needs of its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FinaliseAction {
    /// Bytes wait for port 0: the tail's sink writes them.
    Write,
    /// The task did work and can do more.
    Progress,
    /// The next bytes, or end, of an input port, given as its [`Input`] reads them.
    Input,
    /// Nothing can be done until the host answers the growth the task asks for, or runs its
    /// spill's operation.
    Host,
    /// Every byte the task sends has been taken.
    Finished,
}

impl FinaliseTask {
    /// Make one step. Its queued rows go to port 0 before it takes more, so it holds at most
    /// one batch of rows: a merge's whole output, or a stream's one frame. A merge reads by
    /// stepping its reducer, spill included, and its reducer alone goes on while rows are
    /// queued, as far as its next frame or its next run operation; a stream reads a frame at a
    /// time.
    pub(crate) fn step(&mut self) -> WcolResult<FinaliseAction> {
        if self.tail.sink.pending_port().is_some() {
            return Ok(FinaliseAction::Write);
        }
        if self.ended {
            return Ok(FinaliseAction::Finished);
        }
        let tail = &mut self.tail;
        match &mut self.input {
            // Room for the groups its values hold comes first: the reducer's frame waits
            // until it is granted.
            Input::Merge(m) if m.growth().is_some() => return Ok(FinaliseAction::Host),
            Input::Merge(m) if !m.reduce.finished() => {
                // The finaliser reads each frame's groups where the reducer staged them.
                let (values, room) = (&mut m.values, &mut m.room);
                let keep = |frame: &mut OutputFrame| match frame.groups() {
                    Some(groups) => {
                        Merge::offer(values, room, tail, groups).map_err(WcolError::from)
                    }
                    None => Ok(true),
                };
                return Ok(match m.reduce.step(keep)? {
                    // A reducer that has not finished says so only on a later step.
                    ReduceAction::Progress | ReduceAction::Finished => {
                        // A frame's rows now wait in the tail. The reducer goes on to what it
                        // needs next before they are written, so a run read it asks its host
                        // for is under way while they go to port 0 ([`Self::reducer_waits`]).
                        if self.tail.sink.pending_port().is_some() {
                            m.reduce.step(refuse)?;
                        }
                        FinaliseAction::Progress
                    }
                    ReduceAction::Input => FinaliseAction::Input,
                    // The tail holds no rows here, so a frame is refused only while its values
                    // wait for room for the groups they hold: on the host, as a spill op is.
                    ReduceAction::Output | ReduceAction::Host => FinaliseAction::Host,
                });
            }
            Input::Merge(m) => {
                m.finish(tail)?;
                self.ended = true;
            }
            Input::Stream(s) => match s.next(tail)? {
                Streamed::Frame => {}
                Streamed::Ended => self.ended = true,
                Streamed::NeedBytes => return Ok(FinaliseAction::Input),
            },
            // Its held rows' room comes first, or their spill: nothing is read until the
            // host has answered.
            Input::Rows(r) if r.growth().is_some() || r.spilling().is_some() => {
                return Ok(FinaliseAction::Host)
            }
            Input::Rows(r) => {
                // The rows it spills are written before any more are read.
                if !r.write_spill()? {
                    if !r.ports_ended() {
                        return Ok(FinaliseAction::Input);
                    }
                    self.ended = r.finish(tail)?;
                }
            }
        }
        Ok(FinaliseAction::Progress)
    }

    /// Whether a merge's reducer waits on an operation of its spill. It may have asked as a step
    /// ended short of [`FinaliseAction::Host`]: on its work limit, or on room in port 0.
    pub(crate) fn reducer_waits(&self) -> bool {
        matches!(&self.input, Input::Merge(m) if m.reduce.spill.waits())
    }

    /// The host has answered the growth the task waited on, or run its spill's operation.
    pub(crate) fn complete(&mut self, answer: HostAnswer) -> WcolResult<()> {
        match (&mut self.input, answer) {
            (Input::Merge(m), HostAnswer::Growth(grant)) if m.growth().is_some() => {
                m.grown(grant).map_err(WcolError::from)
            }
            (Input::Merge(m), _) => m.reduce.complete_spill(answer),
            (Input::Rows(rows), _) => rows.complete(answer, &mut self.tail),
            (Input::Stream(_), _) => Err(WcolError::from("spill on a session that does not spill")),
        }
    }
}

/// The tail holds rows, so the reducer's next frame waits: [`Merge::offer`] would refuse it.
fn refuse(_: &mut OutputFrame) -> WcolResult<bool> {
    Ok(false)
}
