//! Hash reducer programs with `OP_HASH_REDUCER_V2`, run by reducer v2 (`wcol-reducer-v2`) on
//! the stream pool (`wcol-reducer-v2/docs/hosting.md`). [`config`] sizes v2 for a program;
//! [`Spill`] turns v2's run operations into the host's R2 spill operations. The stream pool
//! moves bytes between its ports and v2.

mod config;
mod spill;

pub use config::{config, Unsupported};
pub(crate) use spill::{Next, Spill};

use wcol_reducer_v2::{Event, Op, Reducer};

use crate::error::{WcolError, WcolResult};
use crate::program::{decode_hash_reducer_program, stream_program::PlanCursor};
use crate::spill::reducer_spill_session;

/// One reducer v2 task: the reducer, its spill, and where the pool is in v2's protocol.
pub(crate) struct ReducerV2 {
    pub(crate) reducer: Reducer,
    pub(crate) spill: Spill,
    /// The next `step`'s event: the answer to the last action, or `Poll` to see the pending
    /// action again.
    pub(crate) next: Event,
    /// The v2 operation the spill's host operation answers.
    pub(crate) waiting: Option<Op>,
    /// Bytes of the pending `Output` or `Write` already moved.
    pub(crate) moved: usize,
    pub(crate) finished: bool,
    /// What [`Reducer::new`] allocated.
    pub(crate) bytes: usize,
}

impl ReducerV2 {
    /// The host has run the spill's operation: answer the v2 operation waiting on it.
    pub(crate) fn complete_spill(&mut self, ok: bool) -> WcolResult<()> {
        let next = self.spill.complete(ok)?;
        self.publish();
        let op = || {
            self.waiting
                .ok_or_else(|| WcolError::from("spill complete with no v2 operation waiting"))
        };
        self.next = match next {
            Next::Failed => Event::IoFailed(op()?),
            Next::Continue => Event::Poll,
            Next::Done => Event::Done(op()?),
            Next::Host => return Ok(()),
        };
        Ok(())
    }

    /// Report the runs sealed so far and v2's memory where the host reads the engine's spill
    /// counts (`wcs_last_spill_runs`, …): its progress records copy them while spills run.
    pub(crate) fn publish(&self) {
        crate::ops::query::batch::publish_reducer_v2_spill(self.spill.runs_sealed(), self.bytes);
    }

    /// Open the hash reducer program whose body `cur` is at, one input port per scan.
    pub(crate) fn open(
        cur: &mut PlanCursor<'_>,
        input_ports: u32,
        budget_share: u32,
    ) -> WcolResult<Self> {
        let program = decode_hash_reducer_program(cur)?;
        if program.producer_count != input_ports {
            return Err(WcolError::msg(format!(
                "reducer v2 reads {} scans but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        let unsupported =
            |e: Unsupported| WcolError::msg(format!("reducer v2 cannot run this program: {e:?}"));
        let (_, partition) = program.spill.ok_or(unsupported(Unsupported::SpillOff))?;
        let config = config(&program, budget_share).map_err(unsupported)?;
        let failed = |e| WcolError::msg(format!("reducer v2 did not open: {e:?}"));
        let bytes = Reducer::bytes_for(&config).map_err(failed)?;
        Ok(Self {
            reducer: Reducer::new(config).map_err(failed)?,
            spill: Spill::new(reducer_spill_session(partition)),
            next: Event::Poll,
            waiting: None,
            moved: 0,
            finished: false,
            bytes,
        })
    }
}

#[cfg(test)]
mod tests;
