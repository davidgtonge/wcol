//! The finaliser task (`Driver::FinaliseV2`, `wcol-reducer-v2/docs/v2-host.md`, stage 4): the
//! groups of its producers' frames, their [final values](super::values), and the
//! [row tail](super::tail), whose rows or Parquet bytes leave on output port 0. Its input
//! ([`FinaliseInput`]) is one of two:
//!
//! - **Merge**: a v2 reducer merges the producers' frames, then its output's values go to the
//!   tail. Its table is sized to the planned group target as a reducer's is, and past it the
//!   task spills as a reducer does, the coordinator serving the runs. A host that cannot
//!   serve spill refuses the first operation, which fails the task.
//! - **Stream**: one reducer's final groups, each frame's values sent as it lands. No table, so
//!   no bound on the input.

use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::stream::{self, StreamState, HEADER_BYTES, MAX_FRAME};
use wcol_reducer_v2::{Config, ConfigError, Limit};

use wcol_engine::for_v2::error::{WcolError, WcolResult};

use super::tail::Tail;
use super::values::{final_values, ValuesError};
use super::{FinaliseInput, FinaliseProgram};
use crate::port_budget::Slots;
use crate::reducer_v2::{self, schema, sized_config, ReducerV2, Unsupported};

/// A WCS1 partial frame's kind byte.
const PARTIAL: u8 = 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinaliseError {
    /// The program's schema, or a table of its size, that v2 rejects.
    Unsupported(Unsupported),
    /// A streaming finaliser of COUNT(DISTINCT) pairs, which only a merge folds.
    StreamOfPairs,
    /// A streaming finaliser that sorts or limits: it sees a frame's groups at a time.
    StreamSortsOrLimits,
    /// The reducer failed, a spill the host refused included, or wrote bytes that are not
    /// whole WCS1 frames.
    Reducer(String),
    /// A producer's stream that is not whole WCS1 frames.
    Stream(String),
    Values(ValuesError),
    /// A tail step or its sink failed.
    Tail(String),
}

impl From<FinaliseError> for WcolError {
    fn from(e: FinaliseError) -> Self {
        WcolError::msg(format!("v2 finaliser: {e:?}"))
    }
}

/// The v2 config of a merging finaliser of `program` and `spill_target`, on a host whose group
/// target is shared by `budget_share` tasks: a reducer's ([`sized_config`]) with no LIMIT or
/// rank, as the tail sorts and limits.
pub fn config(
    program: &FinaliseProgram,
    spill_target: u64,
    budget_share: u32,
) -> Result<Config, FinaliseError> {
    let schema = schema(&program.group_by, &program.aggregates, &program.catalog)
        .map_err(FinaliseError::Unsupported)?;
    let inputs = program.producer_count as usize;
    sized_config(schema, inputs, Limit::default(), spill_target, budget_share)
        .map_err(FinaliseError::Unsupported)
}

/// Everything a finaliser of `program` holds before it runs, the floor a host reserves, with
/// its pool's slots, one per input and one output: a merge's as a reducer's
/// ([`reducer_v2::task_bytes`]), or a stream's one frame buffer. The final values and the row
/// tail allocate as the engine's tail does: a merge's bounded by its output, a stream's by a
/// frame.
pub fn task_bytes(
    program: &FinaliseProgram,
    budget_share: u32,
    slots: Slots,
) -> Result<usize, FinaliseError> {
    let too_large = FinaliseError::Unsupported(Unsupported::Config(ConfigError::TooLarge));
    match program.input {
        FinaliseInput::Merge { spill_target, .. } => {
            let config = config(program, spill_target, budget_share)?;
            reducer_v2::task_bytes(&config, slots)
                .map_err(|e| FinaliseError::Unsupported(Unsupported::Config(e)))
        }
        FinaliseInput::Stream => MAX_FRAME
            .checked_add(slots.input)
            .and_then(|bytes| bytes.checked_add(slots.output))
            .ok_or(too_large),
    }
}

/// A merging finaliser: its reducer, and its output frames' payloads until it finishes.
pub(crate) struct Merge {
    pub(crate) v2: ReducerV2,
    /// The reducer's output schema: what its frames hold.
    output: Schema,
    pub(crate) payloads: Vec<Vec<u8>>,
}

/// A streaming finaliser: its one producer's frames.
pub(crate) struct Stream {
    schema: Schema,
    pub(crate) stream: StreamState,
}

pub(crate) enum Input {
    /// Boxed: a reducer is many times a stream's state.
    Merge(Box<Merge>),
    Stream(Stream),
}

pub(crate) struct FinaliseV2 {
    pub(crate) input: Input,
    pub(crate) tail: Tail,
    /// The tail's end is queued: nothing more is read.
    pub(crate) ended: bool,
}

/// A threaded native host moves a task between threads (`docs/native-host.md`, section 7).
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<FinaliseV2>();
};

impl FinaliseV2 {
    /// Open `program`, a finaliser of one input port per producer, on a host whose group
    /// target is shared by `budget_share` tasks.
    pub(crate) fn open(
        program: &FinaliseProgram,
        input_ports: u32,
        budget_share: u32,
    ) -> WcolResult<Self> {
        if program.producer_count != input_ports {
            return Err(WcolError::msg(format!(
                "v2 finaliser reads {} producers but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        let streamed = program.input == FinaliseInput::Stream;
        let tail = Tail::open(&program.steps, streamed)?;
        let input = match program.input {
            FinaliseInput::Merge {
                spill_target,
                partition,
            } => {
                let config = config(program, spill_target, budget_share)?;
                let output = config.schema.output().clone();
                let v2 = ReducerV2::new(config, partition)?;
                v2.publish();
                Input::Merge(Box::new(Merge {
                    v2,
                    output,
                    payloads: Vec::new(),
                }))
            }
            FinaliseInput::Stream => {
                let schema = schema(&program.group_by, &program.aggregates, &program.catalog)
                    .map_err(FinaliseError::Unsupported)?;
                if schema.pairs() {
                    return Err(FinaliseError::StreamOfPairs.into());
                }
                Input::Stream(Stream {
                    schema,
                    stream: StreamState::new(vec![0; MAX_FRAME].into_boxed_slice()),
                })
            }
        };
        Ok(Self {
            input,
            tail,
            ended: false,
        })
    }

    /// Every byte is in the output slots.
    pub(crate) fn finished(&self) -> bool {
        self.ended && self.tail.sink.pending_port().is_none()
    }
}

/// Keep in `payloads` the partial frames' payloads of `bytes`, whole WCS1 frames a merge's
/// reducer output.
pub(crate) fn keep_partials(
    payloads: &mut Vec<Vec<u8>>,
    bytes: &[u8],
) -> Result<(), FinaliseError> {
    let mut at = 0;
    while at < bytes.len() {
        let header = bytes
            .get(at..at + HEADER_BYTES)
            .ok_or_else(|| FinaliseError::Reducer("a partial frame header".into()))?;
        let len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
        let payload = bytes
            .get(at + HEADER_BYTES..at + HEADER_BYTES + len)
            .ok_or_else(|| FinaliseError::Reducer("a partial frame payload".into()))?;
        if header[5] == PARTIAL {
            payloads.push(payload.to_vec());
        }
        at += HEADER_BYTES + len;
    }
    Ok(())
}

impl Merge {
    /// The reducer has finished: its groups' final values, and the end, go to `tail`.
    pub(crate) fn finish(&mut self, tail: &mut Tail) -> Result<(), FinaliseError> {
        let payloads: Vec<&[u8]> = self.payloads.iter().map(Vec::as_slice).collect();
        let batch = final_values(&self.output, &payloads).map_err(FinaliseError::Values)?;
        self.payloads = Vec::new();
        tail.push(batch)?;
        tail.end()
    }
}

/// What a streaming finaliser did with its stream.
pub(crate) enum Streamed {
    /// It took a frame: a partial's rows are in the tail.
    Frame,
    /// The next frame has not all arrived.
    NeedBytes,
    /// The stream has ended: so has the tail.
    Ended,
}

impl Stream {
    /// Take the stream's next frame, its rows to `tail`.
    pub(crate) fn next(&mut self, tail: &mut Tail) -> Result<Streamed, FinaliseError> {
        match stream::inspect(&self.stream) {
            stream::StreamStatus::FrameReady(frame) => {
                if frame.kind == stream::FrameKind::Partial {
                    let payload = stream::payload(&self.stream, frame);
                    let batch =
                        final_values(&self.schema, &[payload]).map_err(FinaliseError::Values)?;
                    tail.push(batch)?;
                }
                stream::consume(&mut self.stream, frame);
                Ok(Streamed::Frame)
            }
            stream::StreamStatus::NeedBytes => Ok(Streamed::NeedBytes),
            stream::StreamStatus::Ended => tail.end().map(|()| Streamed::Ended),
            stream::StreamStatus::Invalid(e) => Err(FinaliseError::Stream(format!("{e:?}"))),
        }
    }
}

#[cfg(test)]
mod tests;
