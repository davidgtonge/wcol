//! Hash reducer programs with `OP_HASH_REDUCER`, run by the reducer (`wcol-aggregate`) on the
//! stream pool (`wcol-aggregate/docs/hosting.md`). [`config`] sizes the reducer for a program;
//! [`Spill`] turns the reducer's run operations into the host's R2 spill operations;
//! [`ReduceTask::step`] is the task's step. The stream pool moves bytes between its ports and
//! the reducer.

mod config;
pub mod frames;
pub mod program;
mod step;

pub use config::{
    combiner_config, config, folded, frame_bytes, schema, share_target, task_bytes, SharedTable,
    Unsupported,
};
pub(crate) use config::{sized_config, Output};
pub(crate) use step::ReduceAction;
/// The reducer's config, which [`config`] gives and [`share_target`] sizes, and why one is
/// refused.
pub use wcol_aggregate::{Config, ConfigError};

use std::fmt;

use wcol_aggregate::agg::AggError;
use wcol_aggregate::stream::StreamError;
use wcol_aggregate::text::MAX_TEXT;
use wcol_aggregate::{Action, Event, Invalid, Op, Reducer};

use crate::program::cursor::Cursor;
use crate::program::stream_program::{plan_header, OP_HASH_REDUCER};
use crate::tasks::reduce::program::{
    decode_hash_reducer_program, encode_hash_reducer_body, HashReducerProgram, SpillTarget,
    REDUCER_WIRE_VERSION,
};
use crate::transport::runs::{Next, Spill};
#[cfg(feature = "native")]
use crate::transport::spill::RunBlock;
use crate::transport::spill::{HostAnswer, HostOp, RunParts};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// The reducer's program: `OP_HASH_REDUCER` and its [`HashReducerProgram`].
pub fn encode_program(program: &HashReducerProgram) -> Vec<u8> {
    let mut out = plan_header(OP_HASH_REDUCER, REDUCER_WIRE_VERSION);
    encode_hash_reducer_body(program, &mut out);
    out
}

/// One reducer task: the reducer, its spill, and where it is in the reducer's protocol
/// ([`ReduceTask::step`]).
pub(crate) struct ReduceTask {
    pub(crate) reducer: Reducer,
    pub(crate) spill: Spill,
    /// Which of a job's reducers it is, by the partition it takes.
    pub(crate) partition: u32,
    at: At,
    /// `NeedInput` polls that found no full slot: the reducer was scheduled without work.
    pub(crate) wait_polls: u64,
    /// Nanoseconds of those empty polls.
    pub(crate) wait_ns: u64,
    /// Nanoseconds copying a full input slot into the reducer's spare.
    pub(crate) input_ns: u64,
    /// Nanoseconds encoding an output frame into the slot.
    pub(crate) output_ns: u64,
}

/// Where a reducer task is between two steps.
#[derive(Clone, Copy)]
enum At {
    /// The next step tells the reducer this: the answer to its last action, an input's end, or
    /// `Poll`, to see the pending action again.
    Tell(Event),
    /// The spill has taken `moved` bytes of the reducer's write `op`. The rest follows once no
    /// part waits for the host.
    Writing { op: Op, moved: usize },
    /// The host runs the spill's operation that answers the reducer's: a seal, read or growth.
    Waiting(Op),
    /// The last frame has gone.
    Finished,
}

/// A threaded native host moves a task between threads (`docs/native-host.md`, section 7), so
/// the task must stay `Send`.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<ReduceTask>();
};

impl ReduceTask {
    /// Whether its last frame has gone ([`ReduceAction::Finished`]).
    #[inline]
    pub(crate) fn finished(&self) -> bool {
        matches!(self.at, At::Finished)
    }

    /// The part its spill's waiting put uploads ([`Spill::part`]): the pending write where it
    /// lies in the reducer's block, on a host that takes parts of any size.
    pub(crate) fn upload(&self) -> &[u8] {
        self.spill.part(self.reducer.pending_write())
    }

    /// Where its host writes the `len` bytes of the run read its spill waits on: the
    /// reducer's merge block, which its pending read names again when polled.
    pub(crate) fn read_into(&mut self, len: usize) -> WcolResult<&mut [u8]> {
        if !matches!(self.spill.op(), Some(HostOp::Read(_))) {
            return Err(WcolError::from("run read slot with no pending run read"));
        }
        match wcol_aggregate::step(&mut self.reducer, Event::Poll) {
            Action::Read { buf, .. } if buf.len() == len => Ok(buf),
            _ => Err(WcolError::from(
                "run read slot does not match the pending read",
            )),
        }
    }

    /// Move out the reducer's block that its spill's waiting put or read is of, if one waits and the
    /// block is not out already.
    #[cfg(feature = "native")]
    pub(crate) fn lend_block(&mut self) -> Option<RunBlock> {
        if !self.spill.in_block() {
            return None;
        }
        let (block, at) = self.reducer.lend_block()?;
        RunBlock::new(block.into_vec(), at)
    }

    #[cfg(feature = "native")]
    pub(crate) fn give_back_block(&mut self, lent: RunBlock) -> WcolResult<()> {
        let block = lent.into_block().into_boxed_slice();
        self.reducer.give_back_block(block).map_err(failure)
    }

    /// The host has run the spill's operation: answer the reducer operation waiting on it.
    pub(crate) fn complete_spill(&mut self, answer: HostAnswer) -> WcolResult<()> {
        let next = self.spill.complete(answer)?;
        let (At::Writing { op, .. } | At::Waiting(op)) = self.at else {
            return Err("spill complete with no reducer operation waiting".into());
        };
        self.at = At::Tell(match next {
            Next::Failed => Event::IoFailed(op),
            Next::Done => Event::Done(op),
            Next::Refused => Event::Refused(op),
            // The rest of its write, or its run's commit, comes before the answer.
            Next::Continue | Next::Host => return Ok(()),
        });
        Ok(())
    }

    /// Open the hash reducer program whose body `cur` is at, one input port per scan, its output
    /// slot `slot_bytes`, its runs' parts as the host takes them.
    pub(crate) fn open(
        cur: &mut Cursor<'_>,
        input_ports: u32,
        budget_share: u32,
        slot_bytes: usize,
        parts: RunParts,
    ) -> WcolResult<Self> {
        let program = decode_hash_reducer_program(cur)?;
        if program.producer_count != input_ports {
            return Err(WcolError::from(format!(
                "the reducer reads {} scans but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        let unsupported =
            |e: Unsupported| WcolError::from(e).context("the reducer cannot run this program");
        let (target, partition) = program.spill;
        if target == SpillTarget::HostShare {
            return Err(unsupported(Unsupported::Unsized));
        }
        let config =
            config(&program, budget_share, frame_bytes(slot_bytes)).map_err(unsupported)?;
        Self::new(config, partition, parts)
    }

    /// `partition`'s reducer, of `config`, whose spill runs go to its host in `parts`.
    pub(crate) fn new(config: Config, partition: u32, parts: RunParts) -> WcolResult<Self> {
        let failed =
            |e| WcolError::from(Unsupported::Config(e)).context("the reducer did not open");
        Ok(Self {
            reducer: Reducer::new(config).map_err(failed)?,
            spill: Spill::new(parts),
            partition,
            at: At::Tell(Event::Poll),
            wait_polls: 0,
            wait_ns: 0,
            input_ns: 0,
            output_ns: 0,
        })
    }
}

/// What a failure of the reducer's says and its class: wcol-aggregate's errors, put in words at
/// the crate boundary. A bug's words are its name in the code, for whoever mends it.
pub fn failure(error: wcol_aggregate::Error) -> WcolError {
    use wcol_aggregate::Error;
    let (class, what) = match error {
        Error::OutOfMemory => (
            ErrorClass::Retryable,
            "there is not enough memory for its groups",
        ),
        Error::Io(_) => (
            ErrorClass::Retryable,
            "a spill file could not be written or read",
        ),
        Error::Stream { error, .. } => return stream_error(error),
        Error::Aggregate(why) => return aggregate_error(why),
        Error::KeyTooLong => return key_too_long(),
        Error::PassedRowsOverflow => (
            ErrorClass::BadInput,
            "its inputs hold more rows than can be counted",
        ),
        // A run read back that does not check: storage verifies what it returns, so the
        // reducer wrote or read it wrong.
        Error::CorruptRun(_)
        | Error::Decode { .. }
        | Error::UnexpectedFrame { .. }
        | Error::NoSuchStream(_)
        | Error::NotAsked(_)
        | Error::Internal(_) => return format!("the reducer failed: {error:?}").into(),
    };
    WcolError::new(class, format!("the reducer failed: {what}"))
}

/// A group's key longer than WCOL holds, its limit on a valid request, wherever it is met.
pub fn key_too_long() -> WcolError {
    WcolError::new(
        ErrorClass::Refused,
        "the values a row is grouped by are together longer than a frame holds",
    )
}

/// A text MIN or MAX's value longer than the `most` bytes its query holds, WCOL's limit on a
/// valid request.
pub fn text_too_long(most: usize) -> WcolError {
    let why = match most < MAX_TEXT {
        true => " (a query with more text MINs and MAXes holds shorter values)",
        false => "",
    };
    WcolError::new(
        ErrorClass::Refused,
        format!(
            "a text MIN or MAX's value is longer than {most} bytes: it is refused, never cut{why}"
        ),
    )
}

/// What an aggregate's failure says and its class, wherever it is folded: by a scan's combiner,
/// a reducer, or whoever computes a value from the aggregates, the finaliser or the planner of
/// an answer the footers give.
pub fn aggregate_error(error: AggError) -> WcolError {
    let (class, what) = match error {
        // Text longer than WCOL holds: its limit on a valid request.
        AggError::TooLong => (
            ErrorClass::Refused,
            "a text MIN or MAX's value is longer than a row of groups holds".into(),
        ),
        AggError::Overflow => (
            ErrorClass::BadInput,
            "a SUM, or an integer computed from the aggregates, does not fit in 128 bits".into(),
        ),
        // `Unproven`: a REQUIRED column's aggregate that does not count every row. Such a column
        // has no way to say NULL in its file, so the plan or the engine is wrong.
        AggError::Unproven | AggError::Mismatch | AggError::Full => {
            (ErrorClass::Bug, format!("an aggregate failed: {error:?}"))
        }
    };
    WcolError::new(class, what)
}

/// What a producer's stream's failure says and its class, wherever it is read. One that ended
/// early is what a lost producer looks like from here, and the carry for a cut frame is memory;
/// anything else is a producer or host breaking the WCS1 contract.
pub fn stream_error(error: StreamError) -> WcolError {
    let what = match error {
        StreamError::Truncated | StreamError::MissingEnd => {
            "a task's rows ended early: the task that sends them was lost"
        }
        StreamError::OutOfMemory => "there is not enough memory for the rows a task sends",
        StreamError::BadMagic
        | StreamError::BadVersion(_)
        | StreamError::PayloadTooLarge(_)
        | StreamError::UnknownFrame(_)
        | StreamError::EndWithPayload
        | StreamError::DataAfterEnd
        | StreamError::Overfilled
        | StreamError::InputAfterEof
        | StreamError::AbsentAfterInput
        | StreamError::StillLent => return format!("a task's rows: {error:?}").into(),
    };
    WcolError::new(ErrorClass::Retryable, what)
}

impl Unsupported {
    /// At run time: the planner refuses what the reducer cannot run, so a program that reaches
    /// it unsupported is the plan's bug, unless the allocator refused its tables or their sizes
    /// pass what `usize` counts: those are a valid plan's, as a budget's table or a LIMIT and
    /// OFFSET's groups where `usize` is 32 bits, so WCOL's limit on it.
    pub fn class(&self) -> ErrorClass {
        match self {
            Self::Config(ConfigError::OutOfMemory) => ErrorClass::Retryable,
            Self::Config(ConfigError::TooLarge) => ErrorClass::Refused,
            Self::Config(ConfigError::Invalid(_))
            | Self::NoSuchColumn(_)
            | Self::NotANumber(_)
            | Self::Unsized
            | Self::Invalid(_)
            | Self::Budget(_) => ErrorClass::Bug,
        }
    }
}

impl From<Unsupported> for WcolError {
    fn from(error: Unsupported) -> Self {
        Self::new(error.class(), error.to_string())
    }
}

/// What it says of the query, for its writer: a bug's words are its name in the code.
impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(why) => f.write_str(why),
            Self::Config(ConfigError::Invalid(Invalid::RowTooLarge)) => {
                f.write_str("it has more aggregates than a row of groups holds")
            }
            Self::Config(ConfigError::TooLarge) => {
                f.write_str("its groups need more memory than this machine can address")
            }
            Self::Config(ConfigError::OutOfMemory) => {
                f.write_str("there is not enough memory for its groups")
            }
            Self::Budget(least) => write!(f, "a group takes {least} bytes, more than it may hold"),
            Self::Config(ConfigError::Invalid(_))
            | Self::NoSuchColumn(_)
            | Self::NotANumber(_)
            | Self::Unsized => write!(f, "{self:?}"),
        }
    }
}

#[cfg(test)]
mod tests;
