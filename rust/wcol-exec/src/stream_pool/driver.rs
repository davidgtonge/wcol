//! The task a session runs: which kind a program opens, and how each is stepped.

#[cfg(feature = "native")]
use std::sync::Arc;

use wcol_data::error::{WcolError, WcolResult};

use super::reading::Reading;
use super::{finalise, join, reading, reduce, PoolPorts};
use crate::program::stream_program::{
    plan_operator, OP_FINALISE, OP_HASH_REDUCER, OP_JOIN, OP_PAGE_COMPACT, OP_SCAN,
};
use crate::tasks::finalise::{decode_finalise_program, FinaliseTask};
use crate::tasks::join::{decode_join_program, JoinProgram, JoinTask};
use crate::tasks::page_copy::program::decode_page_copy;
use crate::tasks::page_copy::PageCopy;
use crate::tasks::reduce::ReduceTask;
#[cfg(feature = "native")]
use crate::tasks::scan::held::HeldTable;
use crate::tasks::scan::program::decode_scan_program;
#[cfg(feature = "native")]
use crate::tasks::scan::program::ScanProgram;
use crate::tasks::scan::task::ScanTask;
use crate::transport::ports::{InPort, OutPort, Ports};
use crate::transport::spill::RunParts;

pub(super) enum Driver {
    /// A hash reducer program run by the reducer: its partials leave on output port 0.
    Reduce(Box<ReduceTask>),
    /// A finaliser: its rows leave on output port 0.
    Finalise(Box<FinaliseTask>),
    /// The scan task (`docs/scan-task.md`).
    Scan(Box<Reading<ScanTask>>),
    /// The Parquet concat: the file's bytes leave on output port 0.
    PageCopy(Box<Reading<PageCopy>>),
    /// A join task: its build ports to their ends, then its probe ports.
    Join(Box<JoinTask>),
}

impl Driver {
    /// The task `program` runs, on a host whose spill runs take `parts`.
    pub(super) fn open(
        program: &[u8],
        ports: PoolPorts,
        budget_share: u32,
        parts: RunParts,
    ) -> WcolResult<Self> {
        let (input_ports, output_ports) = (ports.inputs, ports.outputs);
        let output_bytes = ports.slots.output;
        let (op, mut body) = plan_operator(program)?;
        Ok(match op {
            OP_HASH_REDUCER => {
                if output_ports == 0 {
                    return Err(WcolError::from("the reducer needs an output port"));
                }
                Driver::Reduce(Box::new(ReduceTask::open(
                    &mut body,
                    input_ports,
                    budget_share,
                    output_bytes,
                    parts,
                )?))
            }
            OP_FINALISE => {
                if output_ports == 0 {
                    return Err(WcolError::from("a finaliser needs an output port"));
                }
                Driver::Finalise(Box::new(FinaliseTask::open(
                    &decode_finalise_program(program)?,
                    input_ports,
                    budget_share,
                    output_bytes,
                    parts,
                )?))
            }
            OP_SCAN => {
                let program = decode_scan_program(&mut body)?;
                Self::scan(ScanTask::open(&program, output_bytes)?, output_ports)?
            }
            OP_JOIN => Self::open_join(&decode_join_program(&mut body)?, ports, parts)?,
            OP_PAGE_COMPACT => {
                if output_ports == 0 {
                    return Err(WcolError::from("a page copy needs an output port"));
                }
                Driver::PageCopy(Reading::new(PageCopy::open(&decode_page_copy(&mut body)?)?))
            }
            _ => {
                return Err(WcolError::from(format!(
                    "the stream pool runs no opcode {op}"
                )))
            }
        })
    }

    /// The join `program` runs.
    pub(super) fn open_join(
        program: &JoinProgram,
        ports: PoolPorts,
        parts: RunParts,
    ) -> WcolResult<Self> {
        if program.input_ports() != ports.inputs {
            return Err(WcolError::from(format!(
                "the join reads {} ports but the pool has {} input ports",
                program.input_ports(),
                ports.inputs
            )));
        }
        let task = JoinTask::open(program, ports.slots.output, parts)?;
        if task.ports() > ports.outputs {
            return Err(WcolError::from(format!(
                "the join writes {} ports but the pool has {} output ports",
                task.ports(),
                ports.outputs
            )));
        }
        Ok(Driver::Join(Box::new(task)))
    }

    /// The scan `program` runs, of `table` if it reads one in memory.
    #[cfg(feature = "native")]
    pub(super) fn open_scan(
        program: &ScanProgram,
        ports: PoolPorts,
        table: Option<Arc<dyn HeldTable>>,
    ) -> WcolResult<Self> {
        let slot_bytes = ports.slots.output;
        let task = match table {
            Some(table) => ScanTask::open_held(program, slot_bytes, table),
            None => ScanTask::open(program, slot_bytes),
        };
        Self::scan(task?, ports.outputs)
    }

    fn scan(task: ScanTask, output_ports: u32) -> WcolResult<Self> {
        if task.ports() > output_ports {
            return Err(WcolError::from(format!(
                "the scan writes {} ports but the pool has {output_ports} output ports",
                task.ports()
            )));
        }
        Ok(Driver::Scan(Reading::new(task)))
    }

    /// Step the task until it waits on its host or has done `max_work`: the work done, and
    /// whether a growth or a spill operation waits on the host. `touched` gains the ports the
    /// step wrote, or would have: a reducer's and a finaliser's, port 0.
    pub(super) fn step(
        &mut self,
        inputs: &mut [InPort],
        outputs: &mut [OutPort],
        error: &mut Option<WcolError>,
        max_work: u32,
        touched: &mut Ports,
    ) -> (u32, bool) {
        // Each kind's flag is read where its task lies: this runs on every step of a session.
        match self {
            Driver::Reduce(task) => {
                *touched |= 1;
                let work = reduce::step_ports(inputs, outputs, error, task, max_work);
                (work, task.spill.waits())
            }
            // A finaliser's step says whether it waits on its host. One that reads rows or a
            // stream asks only once its queued rows have gone to port 0; a merge's reducer may
            // ask for its next run operation while they wait.
            Driver::Finalise(f) => {
                *touched |= 1;
                finalise::step_ports(inputs, outputs, error, f, max_work)
            }
            Driver::Scan(scan) => {
                let work = reading::step_ports(outputs, error, scan, max_work, touched);
                (work, scan.task.growth().is_some())
            }
            Driver::PageCopy(copy) => {
                let work = reading::step_ports(outputs, error, copy, max_work, touched);
                (work, false)
            }
            Driver::Join(task) => {
                let work = join::step_ports(inputs, outputs, error, task, max_work, touched);
                (work, task.growth().is_some() || task.spilling().is_some())
            }
        }
    }

    /// Whether the task is done and its last output is in the slots. Inlined: a host asks after
    /// every step and every port it moves, and the reducer answers with one comparison.
    #[inline]
    pub(super) fn is_finished(&self) -> bool {
        match self {
            Driver::Reduce(task) => task.finished(),
            Driver::Finalise(f) => f.finished(),
            Driver::Scan(scan) => scan.task.finished(),
            Driver::PageCopy(copy) => copy.task.finished(),
            Driver::Join(task) => task.finished(),
        }
    }
}

/// Repeat `step`, which says whether it moved the task on, until it does not, fails, or has
/// done `max_work`: the work done. A failure is the session's `error`. Every kind of task is
/// stepped through here.
#[inline(always)]
pub(super) fn step_until(
    max_work: u32,
    error: &mut Option<WcolError>,
    mut step: impl FnMut() -> WcolResult<bool>,
) -> u32 {
    let mut work = 0;
    while work < max_work {
        match step() {
            Ok(true) => work += 1,
            Ok(false) => break,
            Err(err) => {
                *error = Some(err);
                break;
            }
        }
    }
    work
}
