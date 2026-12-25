//! Stepping a finaliser between its input slots and output port 0: its input's bytes given as
//! it reads them, a merge's reducer's, a stream's frames or rows, and its tail's written.

use wcol_aggregate::stream::{self, StreamState};
use wcol_data::error::{WcolError, WcolResult};

use super::reduce;
use crate::tasks::finalise::{FinaliseAction, FinaliseError, FinaliseTask, Input, Rows, Tail};
use crate::tasks::row_sink::RowSink;
use crate::transport::ports::{End, InPort, OutPort, Wrote};

/// Step the finaliser until it waits on the host: for input, room in port 0's slot, a growth
/// or a spill operation. Returns the work done and whether it stopped for the last two.
pub(super) fn step_ports(
    inputs: &mut [InPort],
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    f: &mut FinaliseTask,
    max_work: u32,
) -> (u32, bool) {
    let (mut work, mut spill) = (0, false);
    while work < max_work {
        let moved = f.step().and_then(|action| match action {
            FinaliseAction::Write => {
                write_tail(&mut outputs[0], &mut f.tail.sink).map_err(WcolError::from)
            }
            FinaliseAction::Progress => Ok(true),
            FinaliseAction::Input => feed(inputs, f),
            FinaliseAction::Host => {
                spill = true;
                Ok(false)
            }
            FinaliseAction::Finished => Ok(false),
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
    // The rows written so far go when the step ends.
    (work, spill)
}

/// The next bytes, or end, of an input port, as the finaliser's input reads them: whether
/// there was either.
fn feed(inputs: &mut [InPort], f: &mut FinaliseTask) -> WcolResult<bool> {
    match &mut f.input {
        Input::Merge(m) => reduce::feed(inputs, &mut m.reduce),
        Input::Stream(s) => Ok(feed_stream(inputs, &mut s.stream)?),
        Input::Rows(r) => Ok(feed_rows(inputs, r, &mut f.tail)?),
    }
}

/// Write the tail's queued bytes into port 0's slot: whether the tail moved on, bytes
/// going or rows that print none, past a row cap, leaving.
pub(super) fn write_tail(out: &mut OutPort, sink: &mut RowSink) -> Result<bool, FinaliseError> {
    let wrote = out
        .write(|room| {
            let n = sink.write(0, room)?;
            // Nothing written with bytes still queued is a frame that does not fit the room.
            Ok(Some(n).filter(|&n| n > 0 || sink.pending_port().is_none()))
        })
        .map_err(|err: WcolError| FinaliseError::tail(err))?;
    match wrote {
        Wrote::Moved => Ok(true),
        Wrote::Blocked => Ok(false),
        Wrote::TooLarge => Err(FinaliseError::tail("a row frame larger than its slot")),
    }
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
    if let Some(end) = input.take_end() {
        match end {
            End::Absent => stream::absent(stream).map_err(failed)?,
            End::Sent => stream::end(stream),
        }
        return Ok(true);
    }
    Ok(reclaimed)
}

/// A row finaliser's next port's bytes decoded into `tail`, or its end: whether there was
/// either. Its rows go to port 0 before the next, so it holds a slot's rows at most, unless a
/// sort holds them.
fn feed_rows(
    inputs: &mut [InPort],
    rows: &mut Rows,
    tail: &mut Tail,
) -> Result<bool, FinaliseError> {
    if let Some(port) = inputs.iter().position(InPort::full) {
        if let Some(bytes) = inputs[port].bytes() {
            rows.feed(port, bytes, tail)?;
        }
        inputs[port].release();
        return Ok(true);
    }
    let Some(port) = inputs
        .iter_mut()
        .position(|input| input.take_end().is_some())
    else {
        return Ok(false);
    };
    rows.end(port)?;
    Ok(true)
}
