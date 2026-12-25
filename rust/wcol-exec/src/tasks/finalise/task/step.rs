//! The finaliser task's step: what it needs of its host next, in the shape the scan's, the
//! join's and the reducer's steps have.

use wcol_aggregate::OutputFrame;
use wcol_data::error::{WcolError, WcolResult};

use super::{FinaliseTask, Input, Merge, Streamed};
use crate::tasks::reduce::ReduceAction;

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
    /// Make one step. Its queued rows go to port 0 before it reads on, so it holds at most one
    /// batch of rows: a merge's whole output, or a stream's one frame. A merge reads by
    /// stepping its reducer, spill included; a stream, a frame at a time.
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
            Input::Merge(m) if !m.reduce.finished => {
                // The finaliser reads each frame's groups where the reducer staged them.
                let (values, room) = (&mut m.values, &mut m.room);
                let keep = |frame: &mut OutputFrame| match frame.groups() {
                    Some(groups) => {
                        Merge::offer(values, room, tail, groups).map_err(WcolError::from)
                    }
                    None => Ok(true),
                };
                return Ok(match m.reduce.step(keep)? {
                    ReduceAction::Progress | ReduceAction::Finished => FinaliseAction::Progress,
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

    /// The host has answered the growth the task waited on, or run its spill's operation.
    pub(crate) fn complete(&mut self, ok: bool) -> WcolResult<()> {
        match &mut self.input {
            Input::Merge(m) if m.growth().is_some() => m.grown(ok).map_err(WcolError::from),
            Input::Merge(m) => m.reduce.complete_spill(ok),
            Input::Rows(rows) => rows.complete(ok, &mut self.tail),
            Input::Stream(_) => Err(WcolError::from("spill on a session that does not spill")),
        }
    }
}
