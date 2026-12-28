//! What a session's task waits on its host for: a growth, or an operation on a spill run. Which
//! task holds it, and the session's calls that tell the host and take its answer.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::Driver;
use super::StreamPoolSession;
use crate::tasks::finalise::Input;
use crate::tasks::reduce::ReduceTask;
use crate::tasks::row_spill::RowSpill;
use crate::transport::spill::{GrowPlan, HostAnswer, HostOp};
#[cfg(feature = "native")]
use crate::transport::spill::{RunBlock, RunOutcome};

/// The task whose spill may wait on a run operation, for its block.
enum Spills<'a> {
    Reducer(&'a mut ReduceTask),
    Rows(&'a mut RowSpill),
}

impl Driver {
    /// The growth the task waits on its host for: a scan's, a join's, a row finaliser's, or a
    /// merge's that sorts. A reducer's own is among its spill's operations.
    fn growth(&self) -> Option<GrowPlan> {
        match self {
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => m.growth(),
                Input::Rows(rows) => rows.growth(),
                Input::Stream(_) => None,
            },
            Driver::Scan(scan) => scan.task.growth(),
            Driver::Join(join) => join.growth(),
            Driver::Reduce(_) | Driver::PageCopy(_) => None,
        }
    }

    /// The reducer whose groups it spills, if they are what it spills.
    fn reducer(&self) -> Option<&ReduceTask> {
        match self {
            Driver::Reduce(task) => Some(task),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => Some(&m.reduce),
                Input::Rows(_) | Input::Stream(_) => None,
            },
            Driver::Join(_) | Driver::Scan(_) | Driver::PageCopy(_) => None,
        }
    }

    /// The spill of the rows it keeps, if that waits on an operation: a row finaliser's or a join's.
    fn spilling(&self) -> Option<&RowSpill> {
        match self {
            Driver::Finalise(f) => match &f.input {
                Input::Rows(rows) => rows.spilling(),
                Input::Merge(_) | Input::Stream(_) => None,
            },
            Driver::Join(join) => join.spilling(),
            Driver::Reduce(_) | Driver::Scan(_) | Driver::PageCopy(_) => None,
        }
    }

    /// The task whose spill may wait on a run operation, if it is of a kind that spills.
    fn spills(&mut self) -> Option<Spills<'_>> {
        match self {
            Driver::Reduce(task) => Some(Spills::Reducer(task)),
            Driver::Finalise(f) => match &mut f.input {
                Input::Merge(m) => Some(Spills::Reducer(&mut m.reduce)),
                Input::Rows(rows) => rows.spill_mut().map(Spills::Rows),
                Input::Stream(_) => None,
            },
            Driver::Join(join) => Some(Spills::Rows(join.spill_mut())),
            Driver::Scan(_) | Driver::PageCopy(_) => None,
        }
    }
}

impl StreamPoolSession {
    /// What the task waits on its host for. A growth comes before a run operation, in every task
    /// that may wait on both.
    pub fn host_op(&self) -> Option<HostOp> {
        if let Some(plan) = self.driver.growth() {
            return Some(HostOp::Grow(plan));
        }
        match self.driver.reducer() {
            Some(task) => task.spill.op(),
            None => self.driver.spilling()?.host().op(),
        }
    }

    /// The task's number among those of its job that spill, for a host that keeps their runs
    /// together: 0 for the one that spills rows, and past it the reducers, by partition.
    pub fn spill_session(&self) -> u64 {
        let partition = self.driver.reducer().map(|task| task.partition);
        partition.map_or(0, |partition| u64::from(partition) + 1)
    }

    /// The part the pending run put uploads: the task's part buffer, or, when the host takes parts
    /// of any size, the pending write where it lies in the reducer's or the rows' own block.
    pub fn spill_run_upload_body(&self) -> &[u8] {
        match self.driver.reducer() {
            Some(task) => task.upload(),
            None => (self.driver.spilling()).map_or(&[], RowSpill::upload),
        }
    }

    /// Where the host writes the pending run read. That is the rows' own block, or the reducer's
    /// merge block, which its pending read action names again when polled.
    pub fn spill_run_read_slot(&mut self, len: usize) -> WcolResult<*mut u8> {
        let into = match self.driver.spills() {
            Some(Spills::Rows(rows)) => {
                let into = rows.read_into().filter(|into| into.len() == len);
                into.ok_or_else(|| WcolError::from("run read slot does not match a pending read"))?
            }
            Some(Spills::Reducer(task)) => task.read_into(len)?,
            None => return Err(WcolError::from("spill on a session that does not spill")),
        };
        Ok(into.as_mut_ptr())
    }

    /// Move the block the waiting put writes from, or the waiting read fills, out of the session:
    /// the host's I/O owns it, on any thread, and nothing is copied. The task goes no further until
    /// the op is done and the block back ([`Self::spill_run_done`]). Only on a host that takes
    /// parts of any size: another's puts go from the task's part buffer.
    #[cfg(feature = "native")]
    pub fn spill_run_lend(&mut self) -> WcolResult<RunBlock> {
        let lent = match self.driver.spills() {
            Some(Spills::Reducer(task)) => task.lend_block(),
            Some(Spills::Rows(rows)) => rows.lend_block(),
            None => None,
        };
        lent.ok_or_else(|| "no run operation waits with a block to lend".into())
    }

    /// The waiting put or read is done, with the block [`Self::spill_run_lend`] lent for it.
    #[cfg(feature = "native")]
    pub fn spill_run_done(&mut self, lent: RunBlock) -> WcolResult<()> {
        match self.driver.spills() {
            Some(Spills::Reducer(task)) => {
                task.give_back_block(lent)?;
                task.complete_spill(HostAnswer::Run(RunOutcome::Done))
            }
            Some(Spills::Rows(rows)) => {
                rows.give_back_block(lent)?;
                rows.complete(RunOutcome::Done)
            }
            None => Err("spill on a session that does not spill".into()),
        }
    }

    /// The host's answer to the waiting op ([`Self::host_op`]): a reducer's spill op or growth,
    /// or those of a task that keeps rows.
    pub fn complete_spill(&mut self, answer: HostAnswer) -> WcolResult<()> {
        match (&mut self.driver, answer) {
            (Driver::Reduce(task), _) => task.complete_spill(answer),
            (Driver::Scan(scan), HostAnswer::Growth(grant)) => {
                scan.task.grown(grant).map_err(WcolError::from)
            }
            (Driver::Finalise(f), _) => f.complete(answer),
            (Driver::Join(join), _) => join.complete(answer),
            (Driver::Scan(_), HostAnswer::Run(_)) | (Driver::PageCopy(_), _) => {
                Err(WcolError::from("spill on a session that does not spill"))
            }
        }
    }
}
