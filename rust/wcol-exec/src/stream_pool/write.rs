//! A task's bytes into an output port's slot.

use wcol_data::error::{WcolError, WcolResult};

use crate::tasks::scan::task::Written;
use crate::transport::ports::{OutPort, Ports};

/// What writing a port did: moved bytes on, or found no room for them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wrote {
    Moved,
    Blocked,
}

/// Write what the task's `write` puts in `port`'s slot: frames packed while they fit, and
/// a frame that may not fit what is left in the next slot, as the reducer's are.
pub(super) fn write_port(
    outputs: &mut [OutPort],
    touched: &mut Ports,
    port: u32,
    write: impl FnOnce(&mut [u8]) -> WcolResult<Written>,
) -> WcolResult<Wrote> {
    let Some(out) = outputs.get_mut(port as usize) else {
        return Err(WcolError::from(format!(
            "the task writes port {port}, which the pool lacks"
        )));
    };
    *touched |= 1 << port;
    let written = out.len;
    let Some(room) = out.room().filter(|room| !room.is_empty()) else {
        return Ok(Wrote::Blocked);
    };
    match write(room)? {
        Written::Bytes(0) if written > 0 => {
            out.full = true;
            Ok(Wrote::Blocked)
        }
        Written::Bytes(0) => Err(WcolError::from("the task wrote nothing to an empty slot")),
        Written::Bytes(n) => {
            out.len += n;
            Ok(Wrote::Moved)
        }
        // The slot keeps the frame open in it, after what it holds, so it is not published
        // until the frame closes.
        Written::Held => {
            *touched &= !(1 << port);
            Ok(Wrote::Moved)
        }
    }
}
