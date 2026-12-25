//! Stepping a reducer between its input slots and output port 0. A merging finaliser steps its
//! reducer the same way, and keeps the frames ([`step_frames`]).

use wcol_aggregate::OutputFrame;
use wcol_data::error::{WcolError, WcolResult};

use wcol_parquet::clock::{since, tick};

use crate::tasks::reduce::{ReduceAction, ReduceTask};
use crate::transport::ports::{InPort, OutPort, Wrote};

pub(super) fn step_ports(
    inputs: &mut [InPort],
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    task: &mut ReduceTask,
    max_work: usize,
) -> (u32, bool) {
    let out = &mut outputs[0];
    // Each output is one frame, at most the slot (`Config::frame_bytes`), encoded straight
    // into it.
    let to_port = |frame: &mut OutputFrame| {
        let wrote = out.write(|room| {
            let to = room.get_mut(..frame.bytes());
            Ok::<_, WcolError>(to.map(|to| {
                frame.write(to);
                to.len()
            }))
        })?;
        match wrote {
            Wrote::Moved => Ok(true),
            Wrote::Blocked => Ok(false),
            Wrote::TooLarge => Err(WcolError::from(
                "a reducer frame larger than its output slot",
            )),
        }
    };
    // The reducer waits on the host, so the frames it has written go when the step ends.
    step_frames(inputs, error, task, max_work, to_port)
}

/// Step `task` until it waits, spills or has done `max_work`, each output frame to `output`:
/// whether it took the frame, or had no room for it yet. Returns the work done and whether a
/// spill operation waits on the host.
pub(super) fn step_frames(
    inputs: &mut [InPort],
    error: &mut Option<WcolError>,
    task: &mut ReduceTask,
    max_work: usize,
    mut output: impl FnMut(&mut OutputFrame) -> WcolResult<bool>,
) -> (u32, bool) {
    let mut work = 0;
    while work < max_work && !task.finished {
        let moved = task.step(&mut output).and_then(|action| match action {
            ReduceAction::Progress | ReduceAction::Finished => Ok(true),
            ReduceAction::Input => feed(inputs, task),
            ReduceAction::Output | ReduceAction::Host => Ok(false),
        });
        match moved {
            Ok(true) => work += 1,
            Ok(false) => break,
            Err(e) => {
                *error = Some(e);
                break;
            }
        }
    }
    (work as u32, task.spill.op_code() != 0)
}

/// Any port's bytes, lent to the reducer, or its end: whether there was either, or a port
/// took back the buffer it had lent. `false` when every port is waiting on the host and none
/// was given back: a host may wait after a step without progress, so a freed slot is progress.
fn feed(inputs: &mut [InPort], task: &mut ReduceTask) -> WcolResult<bool> {
    let started = tick();
    let fed = next_input(inputs, task)?;
    if fed {
        task.input_ns += since(started);
    } else {
        task.wait_polls += 1;
        task.wait_ns += since(started);
    }
    Ok(fed)
}

fn next_input(inputs: &mut [InPort], task: &mut ReduceTask) -> WcolResult<bool> {
    let mut reclaimed = false;
    for (port, input) in inputs.iter_mut().enumerate() {
        reclaimed |= input.reclaim(|| task.reclaim(port));
        if let Some((buf, len, origin)) = input.lend() {
            task.lend(port, buf, len, origin)?;
            return Ok(true);
        }
        if input.take_end() {
            match input.absent {
                true => task.absent(port),
                false => task.end(port),
            }
            return Ok(true);
        }
    }
    Ok(reclaimed)
}
