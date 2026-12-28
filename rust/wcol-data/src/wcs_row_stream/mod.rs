//! WCS1 `DATA_BATCH` egress / ingress for hash-partitioned row exchange.

use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::wcs::FRAME_END;
use crate::wcs_frame::{self, Carry, Header};

mod egress;
mod forward;
mod ingress;
pub use egress::{RowBatchWcsEgress, SendDictionaries};
pub use forward::RowFrameForward;
pub use ingress::{RowBatchWcsIngress, DECODED_PER_FRAME_BYTE};

/// The frames of one row stream as they arrive: each once, in the order its egress numbered them
/// from 0, and none after its END.
#[derive(Default)]
struct RowFrames {
    carry: Carry,
    due: Due,
}

/// What a row stream has to come.
enum Due {
    /// The frame of this sequence.
    Frame(u32),
    /// Nothing: its END has come.
    Nothing,
}

impl Default for Due {
    fn default() -> Self {
        Self::Frame(0)
    }
}

impl RowFrames {
    /// Pass each frame `input` completes to `frame`, as [`wcs_frame::feed`] does. One lost or
    /// repeated on its way is a bug of what carried it: no carrier may drop or resend a part.
    fn feed(
        &mut self,
        input: &[u8],
        mut frame: impl FnMut(Header, &[u8]) -> WcolResult<()>,
    ) -> WcolResult<()> {
        let Self { carry, due } = self;
        wcs_frame::feed(carry, input, |header, payload| {
            let came = header.sequence;
            *due = match *due {
                Due::Nothing => return Err(WcolError::from("WCS frame after END")),
                Due::Frame(due) if due != came => {
                    let why = format!("WCS frame {came} came where frame {due} was due");
                    return Err(WcolError::from(why));
                }
                Due::Frame(_) if header.frame_type == FRAME_END => Due::Nothing,
                Due::Frame(due) => Due::Frame(due.wrapping_add(1)),
            };
            frame(header, payload)
        })
    }

    /// Whether the stream has ended whole: its END frame, and nothing cut after it. One cut
    /// short is what a lost producer looks like from here.
    fn finish(&self) -> WcolResult<()> {
        let cut = |why| Err(WcolError::new(ErrorClass::Retryable, why));
        match (&self.due, self.carry.is_empty()) {
            (Due::Frame(_), _) => cut("WCS stream ended without END frame"),
            (Due::Nothing, false) => cut("WCS stream ended mid-frame"),
            (Due::Nothing, true) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
