//! Stepping a join task between its input slots and its output ports.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::step_until;
use super::write::write_port;
use crate::tasks::join::{JoinAction, JoinTask};
use crate::transport::ports::{InPort, OutPort, Ports};

/// A join task, and whether it has finished.
pub(super) struct Joining {
    pub(super) task: JoinTask,
    pub(super) finished: bool,
}

/// Step the join task until it waits on the host: for input none of the ports it reads
/// has, room in a port's slot, a growth, or its spill's operation. It reads only its build
/// ports until they have all ended: its probe ports' slots stay full, which holds the probe
/// producers back.
pub(super) fn step_ports(
    inputs: &mut [InPort],
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    join: &mut Joining,
    max_work: u32,
    touched: &mut Ports,
) -> u32 {
    step_until(max_work, error, || {
        if join.finished {
            return Ok(false);
        }
        match join.task.step()? {
            JoinAction::Write { port } => {
                let task = &mut join.task;
                write_port(outputs, touched, port, |out| task.write(port, out))
            }
            JoinAction::Input => feed(inputs, &mut join.task),
            JoinAction::Progress => Ok(true),
            JoinAction::Host => Ok(false),
            JoinAction::Finished => {
                join.finished = true;
                Ok(true)
            }
        }
    })
}

/// The next slot's bytes, or end, of a port the join task reads now: whether there was
/// any.
fn feed(inputs: &mut [InPort], task: &mut JoinTask) -> WcolResult<bool> {
    for port in task.input_ports() {
        let input = &mut inputs[port];
        if let Some(bytes) = input.bytes() {
            task.feed(port, bytes)?;
            input.release();
            return Ok(true);
        }
        if input.take_end().is_some() {
            task.end(port)?;
            return Ok(true);
        }
    }
    Ok(false)
}
