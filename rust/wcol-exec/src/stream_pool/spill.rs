//! What a session's task waits on its host for: a growth, or an operation on a spill run. Which
//! task holds it, and the session's calls that tell the host and take its answer.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::Driver;
use super::StreamPoolSession;
use crate::tasks::finalise::Input;
use crate::tasks::reduce::ReduceTask;
use crate::tasks::row_spill::RowSpill;
use crate::transport::runs::Spill;
use crate::transport::spill::{SPILL_OP_GROW, SPILL_OP_RUN_READ};

/// What a task waits on its host for. A growth comes before a run operation, in every task
/// that may wait on both.
pub(super) enum Wait<'a> {
    /// A growth, encoded: a scan's, a join's, a row finaliser's, or a merge's that sorts.
    Grow(&'a [u8]),
    /// An operation of a reducer's spill, its own growth among them: a reducer's, or a merging
    /// finaliser's.
    Reducer(&'a ReduceTask),
    /// A run operation of the spill of a task that keeps rows: a row finaliser's or a join's.
    Rows(&'a RowSpill),
}

/// The task whose run read the host fills.
enum Reads<'a> {
    Reducer(&'a mut ReduceTask),
    /// Where a row spill's read goes, if it waits on one.
    Rows(Option<&'a mut [u8]>),
}

impl<'a> Wait<'a> {
    fn of_reducer(task: &'a ReduceTask) -> Option<Self> {
        (task.spill.op_code() != 0).then_some(Wait::Reducer(task))
    }

    fn of_rows(growth: Option<&'a [u8]>, spilling: Option<&'a RowSpill>) -> Option<Self> {
        growth.map(Wait::Grow).or(spilling.map(Wait::Rows))
    }

    /// The operation's host spill plan.
    fn runs(&self) -> Option<&'a Spill> {
        match *self {
            Wait::Grow(_) => None,
            Wait::Reducer(task) => Some(&task.spill),
            Wait::Rows(rows) => Some(rows.host()),
        }
    }
}

impl Driver {
    /// What the task waits on its host for, if anything.
    pub(super) fn wait(&self) -> Option<Wait<'_>> {
        match self {
            Driver::Reduce(task) => Wait::of_reducer(task),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => (m.growth().map(Wait::Grow)).or(Wait::of_reducer(&m.reduce)),
                Input::Rows(rows) => Wait::of_rows(rows.growth(), rows.spilling()),
                Input::Stream(_) => None,
            },
            Driver::Scan(scan) => scan.task.growth().map(Wait::Grow),
            Driver::Join(join) => Wait::of_rows(join.task.growth(), join.task.spilling()),
            Driver::PageCopy(_) => None,
        }
    }

    /// The task whose spill waits on a run operation, to fill its read.
    fn reads(&mut self) -> Option<Reads<'_>> {
        match self {
            Driver::Reduce(task) => Some(Reads::Reducer(task)),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) => Some(Reads::Reducer(&mut m.reduce)),
                Input::Rows(rows) if rows.spilling().is_some() => {
                    Some(Reads::Rows(rows.read_into()))
                }
                Input::Rows(_) | Input::Stream(_) => None,
            },
            Driver::Join(join) if join.task.spilling().is_some() => {
                Some(Reads::Rows(join.task.read_into()))
            }
            Driver::Join(_) | Driver::Scan(_) | Driver::PageCopy(_) => None,
        }
    }
}

impl StreamPoolSession {
    pub fn spill_op(&self) -> u8 {
        match self.driver.wait() {
            None => 0,
            Some(Wait::Grow(_)) => SPILL_OP_GROW,
            Some(wait) => wait.runs().map_or(0, Spill::op_code),
        }
    }

    pub fn spill_append_bytes(&self) -> &[u8] {
        match self.driver.wait() {
            None => &[],
            Some(Wait::Grow(plan)) => plan,
            Some(wait) => wait.runs().map_or(&[], Spill::plan),
        }
    }

    /// The part the pending run put uploads: the task's part buffer, or, when the host takes parts
    /// of any size, the pending write where it lies in the reducer's or the rows' own block.
    pub fn spill_run_upload_body(&self) -> &[u8] {
        match self.driver.wait() {
            Some(Wait::Reducer(task)) => task.spill.part(task.reducer.pending_write()),
            Some(Wait::Rows(rows)) => rows.upload(),
            Some(Wait::Grow(_)) | None => &[],
        }
    }

    /// Where the host writes the pending run read. That is the rows' own block, or the reducer's
    /// merge block, which its pending read action names again when polled.
    pub fn spill_run_read_slot(&mut self, len: usize) -> WcolResult<*mut u8> {
        let task = match self.driver.reads() {
            Some(Reads::Rows(into)) => {
                let into = into.filter(|into| into.len() == len);
                let none = "run read slot does not match a pending read";
                return Ok(into.ok_or_else(|| WcolError::from(none))?.as_mut_ptr());
            }
            Some(Reads::Reducer(task)) => task,
            None => return Err(WcolError::from("spill on a session that does not spill")),
        };
        if task.spill.op_code() != SPILL_OP_RUN_READ {
            return Err(WcolError::from("run read slot with no pending run read"));
        }
        match wcol_aggregate::step(&mut task.reducer, wcol_aggregate::Event::Poll) {
            wcol_aggregate::Action::Read { buf, .. } if buf.len() == len => Ok(buf.as_mut_ptr()),
            _ => Err(WcolError::from(
                "run read slot does not match the pending read",
            )),
        }
    }

    /// The host ran the waiting op: a reducer's spill op or growth, or those of a task that
    /// keeps rows.
    pub fn complete_spill(&mut self, ok: bool) -> WcolResult<()> {
        match &mut self.driver {
            Driver::Reduce(task) => task.complete_spill(ok),
            Driver::Scan(scan) => scan.task.grown(ok).map_err(WcolError::from),
            Driver::Finalise(f) => f.complete(ok),
            Driver::Join(join) => join.task.complete(ok),
            Driver::PageCopy(_) => Err(WcolError::from("spill on a session that does not spill")),
        }
    }
}
