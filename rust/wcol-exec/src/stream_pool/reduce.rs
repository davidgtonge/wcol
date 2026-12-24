//! Stepping a reducer between its input slots and output port 0. A merging finaliser steps its
//! reducer the same way, and keeps the frames ([`step_frames`]).

use wcol_aggregate::OutputFrame;
use wcol_data::error::{WcolError, WcolResult};

use crate::tasks::reduce::{failure, ReduceTask};
use crate::tasks::scan::timings::{since, tick};
use crate::transport::ports::{InPort, OutPort};
use crate::transport::spill::GrowPlan;

pub(super) fn step_ports(
    inputs: &mut [InPort],
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    task: &mut ReduceTask,
    max_work: usize,
) -> (u32, bool) {
    let out = &mut outputs[0];
    let to_port = |frame: &mut OutputFrame| {
        let written = out.len;
        let Some(room) = out.room() else {
            return Ok(false);
        };
        // Each output is one frame, at most the slot (`Config::frame_bytes`), encoded
        // straight into it: one that does not fit what is left starts the next slot, so
        // every slot holds whole frames.
        let Some(to) = room.get_mut(..frame.bytes()) else {
            if written == 0 {
                return Err(WcolError::from(
                    "a reducer frame larger than its output slot",
                ));
            }
            out.full = true;
            return Ok(false);
        };
        frame.write(to);
        out.len += frame.bytes();
        out.full = out.len == out.cap();
        Ok(true)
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
    use wcol_aggregate::{step, Action, Event};
    let mut work = 0;
    while work < max_work && !task.finished && task.spill.op_code() == 0 {
        let event = std::mem::replace(&mut task.next, Event::Poll);
        let done = |moved: &mut usize, n: usize, len: usize, op| {
            *moved += n;
            (*moved == len).then(|| {
                *moved = 0;
                Event::Done(op)
            })
        };
        let result = match step(&mut task.reducer, event) {
            Action::NeedInput => {
                let started = tick();
                next_input(inputs, &mut task.reducer).map(|event| match event {
                    Some(event) => {
                        task.input_ns += since(started);
                        task.next = event;
                        true
                    }
                    None => {
                        task.wait_polls += 1;
                        task.wait_ns += since(started);
                        false
                    }
                })
            }
            Action::Output { op, mut frame } => {
                let started = tick();
                let took = output(&mut frame);
                task.output_ns += since(started);
                took.inspect(|&took| {
                    if took {
                        task.next = Event::Done(op);
                    }
                })
            }
            Action::Write { op, run, bytes } => {
                task.waiting = Some(op);
                task.spill.write(run, &bytes[task.moved..]).map(|n| {
                    if let Some(event) = done(&mut task.moved, n, bytes.len(), op) {
                        task.next = event;
                    }
                    true
                })
            }
            Action::Seal { op, run } => {
                task.waiting = Some(op);
                task.spill.seal(run).map(|()| true)
            }
            Action::Read {
                op,
                run,
                offset,
                until,
                buf,
            } => {
                task.waiting = Some(op);
                task.spill
                    .read(run, offset, buf.len(), until)
                    .map(|()| true)
            }
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => {
                task.waiting = Some(op);
                task.spill.grow(GrowPlan {
                    extra_bytes: extra_bytes as u64,
                    temporary_bytes: temporary_bytes as u64,
                    or_spill_rows: false,
                });
                Ok(true)
            }
            Action::Finished => {
                task.finished = true;
                Ok(true)
            }
            Action::Failed(e) => Err(failure(e)),
        };
        match result {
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

/// The reducer asks only once every open stream waits, so any port's bytes, lent, or end
/// will do; and each stream has read every whole frame in the buffer it was lent, so it
/// gives it back. An absent port is a producer that never opened its stream: it sent this
/// reducer nothing. `None` when every port is waiting on the host and none was given back:
/// a host may wait after a step without progress, so a freed slot is progress, a `Poll`.
fn next_input(
    inputs: &mut [InPort],
    reducer: &mut wcol_aggregate::Reducer,
) -> WcolResult<Option<wcol_aggregate::Event>> {
    use wcol_aggregate::{input_lend, input_reclaim, Event};
    let failed = |err| WcolError::from(format!("reducer input: {err:?}"));
    let mut reclaimed = false;
    for (port, input) in inputs.iter_mut().enumerate() {
        reclaimed |= input.reclaim(|| input_reclaim(reducer, port));
        if let Some((buf, len, origin)) = input.lend() {
            input_lend(reducer, port, buf, len, origin).map_err(failed)?;
            return Ok(Some(Event::Poll));
        }
        if input.take_end() {
            let stream = port;
            return Ok(Some(if input.absent {
                Event::InputAbsent { stream }
            } else {
                Event::InputEnded { stream }
            }));
        }
    }
    Ok(reclaimed.then_some(Event::Poll))
}
