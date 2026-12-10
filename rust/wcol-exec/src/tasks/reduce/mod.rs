//! Hash reducer programs with `OP_HASH_REDUCER`, run by the reducer (`wcol-aggregate`) on the
//! stream pool (`wcol-aggregate/docs/hosting.md`). [`config`] sizes the reducer for a program;
//! [`Spill`] turns the reducer's run operations into the host's R2 spill operations. The stream
//! pool moves bytes between its ports and the reducer.

mod config;
pub mod frames;
pub mod program;
mod spill;

pub(crate) use config::sized_config;
pub use config::{combiner_config, config, folded, schema, task_bytes, Unsupported};
pub(crate) use spill::{Next, Spill};

use wcol_aggregate::schema::Schema;
use wcol_aggregate::{Config, Event, Op, Reducer};

use crate::program::stream_program::{plan_header, PlanCursor, OP_HASH_REDUCER};
use crate::tasks::reduce::program::{
    decode_hash_reducer_program, encode_hash_reducer_body, HashReducerProgram,
};
use crate::transport::spill::reducer_spill_session;
use wcol_data::error::{WcolError, WcolResult};

/// The reducer's program: `OP_HASH_REDUCER` and its [`HashReducerProgram`].
pub fn encode_program(program: &HashReducerProgram) -> Vec<u8> {
    let mut out = plan_header(OP_HASH_REDUCER);
    encode_hash_reducer_body(program, &mut out);
    out
}

/// One reducer task: the reducer, its spill, and where the pool is in the reducer's protocol.
pub(crate) struct ReduceTask {
    pub(crate) reducer: Reducer,
    pub(crate) spill: Spill,
    /// The next `step`'s event: the answer to the last action, or `Poll` to see the pending
    /// action again.
    pub(crate) next: Event,
    /// The reducer operation the spill's host operation answers.
    pub(crate) waiting: Option<Op>,
    /// Bytes of the pending `Output` or `Write` already moved.
    pub(crate) moved: usize,
    pub(crate) finished: bool,
    /// `NeedInput` polls that found no full slot: the reducer was scheduled without work.
    pub(crate) wait_polls: u64,
    /// Nanoseconds of those empty polls.
    pub(crate) wait_ns: u64,
    /// Nanoseconds copying a full input slot into the reducer's spare.
    pub(crate) input_ns: u64,
    /// Nanoseconds copying an output frame into the slot.
    pub(crate) output_ns: u64,
    /// Bytes of output frames copied into the slot (copy 3).
    pub(crate) output_bytes: u64,
    /// When the planner asked this producer to populate a subset of a union schema,
    /// output frames are projected onto `to` before they leave the task.
    pub(crate) emit: Option<EmitPad>,
    /// Projected output of the current `Output` action, if any.
    pub(crate) emitted: Option<Vec<u8>>,
}

/// Complementary producers share a grouping key and the query's folded aggregate list.
pub(crate) struct EmitPad {
    pub(crate) from: Schema,
    pub(crate) to: Schema,
}

/// A threaded native host moves a task between threads (`docs/native-host.md`, section 7), so
/// the task must stay `Send`.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<ReduceTask>();
};

impl ReduceTask {
    /// The host has run the spill's operation: answer the reducer operation waiting on it.
    pub(crate) fn complete_spill(&mut self, ok: bool) -> WcolResult<()> {
        let next = self.spill.complete(ok)?;
        let op = || {
            self.waiting
                .ok_or_else(|| WcolError::from("spill complete with no reducer operation waiting"))
        };
        self.next = match next {
            Next::Failed => Event::IoFailed(op()?),
            Next::Continue => Event::Poll,
            Next::Done => Event::Done(op()?),
            Next::Host => return Ok(()),
        };
        Ok(())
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
                "the reducer reads {} scans but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        let unsupported =
            |e: Unsupported| WcolError::msg(format!("the reducer cannot run this program: {e:?}"));
        let (_, partition) = program.spill.ok_or(unsupported(Unsupported::SpillOff))?;
        let config = config(&program, budget_share).map_err(unsupported)?;
        let emit = match &program.emit_aggregates {
            Some(aggs) => {
                let to = schema(&program.group_by, aggs, &program.catalog).map_err(unsupported)?;
                let from = config.schema.clone();
                let src = from.output();
                (src.specs() != to.specs() || src.key_parts() != to.key_parts())
                    .then_some(EmitPad { from, to })
            }
            None => None,
        };
        let mut opened = Self::new(config, partition)?;
        opened.emit = emit;
        Ok(opened)
    }

    /// A reducer of `config` whose spill runs are `partition`'s session's.
    pub(crate) fn new(config: Config, partition: u32) -> WcolResult<Self> {
        let failed = |e| WcolError::msg(format!("the reducer did not open: {e:?}"));
        Ok(Self {
            reducer: Reducer::new(config).map_err(failed)?,
            spill: Spill::new(reducer_spill_session(partition)),
            next: Event::Poll,
            waiting: None,
            moved: 0,
            finished: false,
            wait_polls: 0,
            wait_ns: 0,
            input_ns: 0,
            output_ns: 0,
            output_bytes: 0,
            emit: None,
            emitted: None,
        })
    }
}

#[cfg(test)]
mod tests;
