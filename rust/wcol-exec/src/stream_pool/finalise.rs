//! Stepping a finaliser between its input slots and output port 0, by what it reads: a merge's
//! reducer, a stream's frames, or rows.

use wcol_aggregate::stream::{self, StreamState};
use wcol_aggregate::OutputFrame;
use wcol_data::error::WcolError;

use super::reduce;
use crate::tasks::finalise::{FinaliseError, FinaliseTask, Input, Merge, Rows, Streamed, Tail};
use crate::tasks::row_sink::RowSink;
use crate::transport::ports::{InPort, OutPort};

/// A finaliser sends its queued rows to port 0 before it reads on, so it holds at most one
/// batch of rows: a merge's whole output, or a stream's one frame. A merge reads by
/// stepping its reducer, spill included; a stream, a frame at a time.
pub(super) fn step_ports(
    inputs: &mut [InPort],
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    f: &mut FinaliseTask,
    max_work: usize,
) -> (u32, bool) {
    let (mut work, mut spill) = (0, false);
    while work < max_work && error.is_none() {
        let result = if f.tail.sink.pending_port().is_some() {
            write_tail(&mut outputs[0], &mut f.tail.sink).map_err(WcolError::from)
        } else if f.ended {
            break;
        } else {
            match &mut f.input {
                // Room for the groups its values hold comes first: the reducer's frame
                // waits until it is granted.
                Input::Merge(m) if m.growth().is_some() => {
                    spill = true;
                    break;
                }
                Input::Merge(m) if !m.reduce.finished => {
                    // The finaliser reads each frame's groups where the reducer staged them,
                    // and refuses a frame while the tail's rows wait for room in port 0, or
                    // while its values wait for room for the groups they hold.
                    let (values, room, tail) = (&mut m.values, &mut m.room, &mut f.tail);
                    let keep = |frame: &mut OutputFrame| match frame.groups() {
                        Some(groups) => {
                            Merge::offer(values, room, tail, groups).map_err(WcolError::from)
                        }
                        None => Ok(true),
                    };
                    let (n, waits) =
                        reduce::step_frames(inputs, error, &mut m.reduce, max_work - work, keep);
                    work += n as usize;
                    // A frame refused for room waits on the host as a spill op does.
                    spill = waits || m.growth().is_some();
                    if spill || n == 0 {
                        break;
                    }
                    continue;
                }
                Input::Merge(m) => m.finish(&mut f.tail).map(|()| {
                    f.ended = true;
                    true
                }),
                Input::Stream(s) => match s.next(&mut f.tail) {
                    Ok(Streamed::Frame) => Ok(true),
                    Ok(Streamed::Ended) => {
                        f.ended = true;
                        Ok(true)
                    }
                    Ok(Streamed::NeedBytes) => feed_stream(inputs, &mut s.stream),
                    Err(e) => Err(e),
                },
                // Its held rows' room comes first, or their spill: nothing is read until
                // the host has answered.
                Input::Rows(r) if r.growth().is_some() || r.spilling().is_some() => {
                    spill = true;
                    break;
                }
                Input::Rows(r) => feed_rows(inputs, r, &mut f.tail, &mut f.ended),
            }
            .map_err(WcolError::from)
        };
        match result {
            Ok(true) => work += 1,
            Ok(false) => break,
            Err(e) => *error = Some(e),
        }
    }
    // The rows written so far go when the step ends.
    (work as u32, spill)
}

/// Write the tail's queued bytes into port 0's slot: whether the tail moved on, bytes
/// going or rows that print none, past a row cap, leaving.
pub(super) fn write_tail(out: &mut OutPort, sink: &mut RowSink) -> Result<bool, FinaliseError> {
    let written = out.len;
    let Some(room) = out.room() else {
        return Ok(false);
    };
    if room.is_empty() {
        out.full = true;
        return Ok(false);
    }
    let n = sink.write(0, room).map_err(FinaliseError::tail)?;
    if n == 0 && sink.pending_port().is_none() {
        return Ok(true);
    }
    // A frame that does not fit what is left goes in the next slot.
    if n == 0 && written == 0 {
        return Err(FinaliseError::tail("a row frame larger than its slot"));
    }
    out.len += n;
    out.full = n == 0 || out.len == out.cap();
    Ok(n > 0)
}

/// A streaming finaliser's one port's bytes lent to its stream, or its end: whether there
/// were any, or the stream gave back the buffer it was lent, which it does first, since it
/// needs bytes. A host may wait after a step without progress, so a freed slot is progress.
fn feed_stream(inputs: &mut [InPort], stream: &mut StreamState) -> Result<bool, FinaliseError> {
    let failed = FinaliseError::Stream;
    let input = &mut inputs[0];
    let reclaimed = input.reclaim(|| stream::reclaim(stream));
    if let Some((buf, len, origin)) = input.lend() {
        return stream::lend(stream, buf, len, origin)
            .map(|()| true)
            .map_err(failed);
    }
    if input.take_end() {
        match input.absent {
            true => stream::absent(stream).map_err(failed)?,
            false => stream::end(stream),
        }
        return Ok(true);
    }
    Ok(reclaimed)
}

/// A row finaliser's next port's bytes decoded into `tail`, or its end, then `tail`'s:
/// whether there was any. Its rows go to port 0 before the next, so it holds a slot's rows
/// at most, unless a sort holds them, and those it spills are written before any more. `ended`
/// once every port has, and `tail`.
fn feed_rows(
    inputs: &mut [InPort],
    rows: &mut Rows,
    tail: &mut Tail,
    ended: &mut bool,
) -> Result<bool, FinaliseError> {
    if rows.write_spill()? {
        return Ok(true);
    }
    if let Some(port) = inputs.iter().position(InPort::full) {
        if let Some(bytes) = inputs[port].bytes() {
            rows.feed(port, bytes, tail)?;
        }
        inputs[port].release();
        return Ok(true);
    }
    let Some(port) = inputs.iter_mut().position(InPort::take_end) else {
        if rows.ports_ended() {
            *ended = rows.finish(tail)?;
            return Ok(true);
        }
        return Ok(false);
    };
    rows.end(port)?;
    Ok(true)
}
