//! Hash reducer programs with `OP_HASH_REDUCER_V2`, run by reducer v2 (`wcol-reducer-v2`) on
//! the stream pool (`wcol-reducer-v2/docs/hosting.md`). [`config`] sizes v2 for a program;
//! [`Spill`] turns v2's run operations into the host's R2 spill operations. The stream pool
//! moves bytes between its ports and v2.

mod config;
pub mod frames;
mod spill;

pub(crate) use config::sized_config;
pub use config::{combiner_config, config, folded, schema, task_bytes, Unsupported};
pub(crate) use spill::{Next, Spill};

use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::{Config, Event, Op, Reducer};

use wcol_engine::for_v2::error::{WcolError, WcolResult};
use wcol_engine::for_v2::program::{
    decode_hash_reducer_program, encode_hash_reducer_body, plan_header, HashReducerProgram,
    PlanCursor, OP_HASH_REDUCER_V2,
};
use wcol_engine::for_v2::spill::reducer_spill_session;

/// Reducer v2's program, `OP_HASH_REDUCER_V2`: the engine's hash reducer body under v2's
/// opcode, so one decoder reads both.
pub fn encode_program(program: &HashReducerProgram) -> Vec<u8> {
    let mut out = plan_header(OP_HASH_REDUCER_V2);
    encode_hash_reducer_body(program, &mut out);
    out
}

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
    /// `NeedInput` polls that found no full slot: the reducer was scheduled without work.
    pub(crate) wait_polls: u64,
    /// Nanoseconds of those empty polls.
    pub(crate) wait_ns: u64,
    /// Nanoseconds copying a full input slot into the reducer's spare.
    pub(crate) input_ns: u64,
    /// Nanoseconds copying an output frame into the slot.
    pub(crate) output_ns: u64,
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
/// v2's drivers must stay `Send`. The session is not yet: the engine's driver holds its spill
/// bridge in an `Rc`, until cut-over deletes it.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<ReducerV2>();
};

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
        wcol_engine::for_v2::query::publish_reducer_v2_spill(self.spill.runs_sealed(), self.bytes);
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

    /// A v2 reducer of `config` whose spill runs are `partition`'s session's.
    pub(crate) fn new(config: Config, partition: u32) -> WcolResult<Self> {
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
            wait_polls: 0,
            wait_ns: 0,
            input_ns: 0,
            output_ns: 0,
            emit: None,
            emitted: None,
        })
    }
}

#[cfg(test)]
mod tests;
