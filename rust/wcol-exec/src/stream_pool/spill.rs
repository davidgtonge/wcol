//! What a session's task waits on its host for: a growth, or an operation on a spill run. Which
//! task holds it, and the session's calls that tell the host and take its answer.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::Driver;
use super::StreamPoolSession;
use crate::tasks::finalise::Input;
use crate::tasks::reduce::{ReduceTask, Spill};
use crate::tasks::row_spill::RowSpill;
use crate::transport::spill::{SPILL_OP_GROW, SPILL_OP_RUN_READ};

impl Driver {
    /// The reducer whose spill the host serves: a reducer's, or a merging finaliser's.
    pub(super) fn reduce_task(&self) -> Option<&ReduceTask> {
        match self {
            Driver::Reduce(task) => Some(task),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => Some(&m.reduce),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Scan(_) | Driver::PageCopy(_) | Driver::Join(_) => None,
        }
    }

    pub(super) fn reduce_task_mut(&mut self) -> Option<&mut ReduceTask> {
        match self {
            Driver::Reduce(task) => Some(task),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) => Some(&mut m.reduce),
                Input::Stream(_) | Input::Rows(_) => None,
            },
            Driver::Scan(_) | Driver::PageCopy(_) | Driver::Join(_) => None,
        }
    }

    /// The run operations the host serves: a reducer's, a row finaliser's or a join's.
    pub(super) fn runs(&self) -> Option<&Spill> {
        match self.row_spill() {
            Some(rows) => Some(rows.host()),
            None => self.reduce_task().map(|task| &task.spill),
        }
    }

    /// The spill of a task that keeps rows, once it waits on a run operation.
    pub(super) fn row_spill(&self) -> Option<&RowSpill> {
        match self {
            Driver::Finalise(f) => match &f.input {
                Input::Rows(rows) => rows.spilling(),
                Input::Merge(_) | Input::Stream(_) => None,
            },
            Driver::Join(join) => join.task.spilling(),
            _ => None,
        }
    }

    /// Where the run read that spill waits on goes, if it waits on one.
    pub(super) fn row_read(&mut self) -> Option<&mut [u8]> {
        match self {
            Driver::Finalise(f) => match &mut f.input {
                Input::Rows(rows) => rows.read_into(),
                Input::Merge(_) | Input::Stream(_) => None,
            },
            Driver::Join(join) => join.task.read_into(),
            _ => None,
        }
    }

    /// The growth a task that keeps rows waits on, encoded: a top-k's, a row finaliser's, or a
    /// merge's that sorts.
    pub(super) fn growth(&self) -> Option<&[u8]> {
        match self {
            Driver::Scan(scan) => scan.task.growth(),
            Driver::Finalise(f) => match &f.input {
                Input::Rows(rows) => rows.growth(),
                Input::Merge(m) => m.growth(),
                Input::Stream(_) => None,
            },
            Driver::Join(join) => join.task.growth(),
            Driver::Reduce(_) | Driver::PageCopy(_) => None,
        }
    }
}

impl StreamPoolSession {
    pub fn spill_op(&self) -> u8 {
        match self.driver.growth() {
            Some(_) => SPILL_OP_GROW,
            None => self.driver.runs().map_or(0, Spill::op_code),
        }
    }

    pub fn spill_append_bytes(&self) -> &[u8] {
        match self.driver.growth() {
            Some(plan) => plan,
            None => self.driver.runs().map_or(&[], Spill::plan),
        }
    }

    /// The part the pending run put uploads: the task's part buffer, or, when the host takes parts
    /// of any size, the pending write where it lies in the reducer's or the rows' own block.
    pub fn spill_run_upload_body(&self) -> &[u8] {
        match self.driver.row_spill() {
            Some(rows) => rows.upload(),
            None => self
                .driver
                .reduce_task()
                .map_or(&[], |task| task.spill.part(task.reducer.pending_write())),
        }
    }

    /// Where the host writes the pending run read. That is the rows' own block, or the reducer's
    /// merge block, which its pending read action names again when polled.
    pub fn spill_run_read_slot(&mut self, len: usize) -> WcolResult<*mut u8> {
        if self.driver.row_spill().is_some() {
            let into = self.driver.row_read().filter(|into| into.len() == len);
            let none = "run read slot does not match a pending read";
            return Ok(into.ok_or_else(|| WcolError::from(none))?.as_mut_ptr());
        }
        let task = self
            .driver
            .reduce_task_mut()
            .ok_or_else(|| WcolError::from("spill on a session that does not spill"))?;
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
        let no_spill = || WcolError::from("spill on a session that does not spill");
        match &mut self.driver {
            Driver::Reduce(task) => task.complete_spill(ok),
            Driver::Scan(scan) => scan.task.grown(ok).map_err(WcolError::from),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) if m.growth().is_some() => m.grown(ok).map_err(WcolError::from),
                Input::Merge(m) => m.reduce.complete_spill(ok),
                Input::Rows(rows) => rows.complete(ok, &mut f.tail),
                Input::Stream(_) => Err(no_spill()),
            },
            Driver::Join(join) => join.task.complete(ok),
            Driver::PageCopy(_) => Err(no_spill()),
        }
    }
}
