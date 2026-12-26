//! A task's bytes into one of a pool's output ports.

use wcol_data::error::{WcolError, WcolResult};

use crate::tasks::scan::task::Written;
use crate::transport::ports::{OutPort, Ports, Wrote};

/// Write what the task's `write` puts in `port`'s slot: whether it moved bytes on, or found
/// no room for them yet.
pub(super) fn write_port(
    outputs: &mut [OutPort],
    touched: &mut Ports,
    port: u32,
    write: impl FnOnce(&mut [u8]) -> WcolResult<Written>,
) -> WcolResult<bool> {
    let Some(out) = outputs.get_mut(port as usize) else {
        return Err(WcolError::from(format!(
            "the task writes port {port}, which the pool lacks"
        )));
    };
    *touched |= 1 << port;
    let mut held = false;
    let wrote = out.write(|room| {
        write(room).map(|written| match written {
            Written::Bytes(0) => None,
            Written::Bytes(n) => Some(n),
            Written::Held => {
                held = true;
                Some(0)
            }
        })
    })?;
    // A slot that keeps a frame open in it, after what it holds, is not published until the
    // frame closes.
    if held {
        *touched &= !(1 << port);
    }
    match wrote {
        Wrote::Moved => Ok(true),
        Wrote::Blocked => Ok(false),
        Wrote::TooLarge => Err(WcolError::from("the task wrote nothing to an empty slot")),
    }
}
