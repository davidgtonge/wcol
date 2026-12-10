//! The finaliser task (`Driver::Finalise`, `wcol-aggregate/docs/one-host.md`, stage 4): the
//! groups of its producers' frames, their [final values](super::values), and the
//! [row tail](super::tail), whose rows or Parquet bytes leave on output port 0. Its input
//! ([`FinaliseInput`]) is one of two:
//!
//! - **Merge**: a reducer merges the producers' frames, then its output's values go to the
//!   tail. Its table is sized to the planned group target as a reducer's is, and past it the
//!   task spills as a reducer does, the coordinator serving the runs. A host that cannot
//!   serve spill refuses the first operation, which fails the task.
//! - **Stream**: one reducer's final groups, each frame's values sent as it lands. No table, so
//!   no bound on the input.
//! - **Rows**: each producer's row frames, decoded with that producer's dictionaries, each
//!   slot's rows sent as it lands. A sort holds them all, and so does a late read's
//!   join. With no producers the tail ends as the task opens.

use std::collections::HashMap;

use wcol_aggregate::stream;
use wcol_aggregate::stream::{StreamState, HEADER_BYTES, MAX_FRAME};
use wcol_aggregate::{Config, ConfigError, Limit};

use wcol_data::error::{WcolError, WcolResult};
use wcol_data::RowBatchWcsIngress;

use super::tail::Tail;
use super::values::{FinalValues, ValuesError};
use super::{FinaliseInput, FinaliseProgram};
use crate::tasks::reduce;
use crate::tasks::reduce::{schema, sized_config, Output, ReduceTask, Unsupported};
use crate::transport::port_budget::Slots;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinaliseError {
    /// The program's schema, or a table of its size, that the reducer rejects.
    Unsupported(Unsupported),
    /// A streaming finaliser of COUNT(DISTINCT) pairs, which only a merge folds.
    StreamOfPairs,
    /// A streaming finaliser that sorts, limits or joins rows by id: it sees a frame's groups
    /// at a time.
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
        WcolError::msg(format!("finaliser: {e:?}"))
    }
}

/// The reducer config of a merging finaliser of `program` and `spill_target`, on a host whose group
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
    let limit = Limit::default();
    sized_config(
        schema,
        inputs,
        limit,
        spill_target,
        budget_share,
        Output::WHOLE,
    )
    .map_err(FinaliseError::Unsupported)
}

/// Everything a finaliser of `program` holds before it runs, the floor a host reserves, with
/// its pool's slots, one per input and one output: a merge's as a reducer's
/// ([`reduce::task_bytes`]), a stream's one frame buffer, or rows' part of a frame a port.
/// The final values and the row tail allocate on top of this: a merge's bounded by
/// its output, a stream's by a frame, rows' by a slot unless a sort holds them all.
pub fn task_bytes(
    program: &FinaliseProgram,
    budget_share: u32,
    slots: Slots,
) -> Result<usize, FinaliseError> {
    let too_large = FinaliseError::Unsupported(Unsupported::Config(ConfigError::TooLarge));
    match program.input {
        FinaliseInput::Merge { spill_target, .. } => {
            let config = config(program, spill_target, budget_share)?;
            reduce::task_bytes(&config, slots)
                .map_err(|e| FinaliseError::Unsupported(Unsupported::Config(e)))
        }
        FinaliseInput::Stream => MAX_FRAME
            .checked_add(slots.input)
            .and_then(|bytes| bytes.checked_add(slots.output))
            .ok_or(too_large),
        FinaliseInput::Rows => MAX_FRAME
            .checked_add(slots.input)
            .and_then(|port| port.checked_mul(program.producer_count as usize))
            .and_then(|bytes| bytes.checked_add(slots.output))
            .ok_or(too_large),
    }
}

/// A merging finaliser: its reducer, and its output's groups until it finishes.
pub(crate) struct Merge {
    pub(crate) reduce: ReduceTask,
    /// The groups of the reducer's output frames so far, as final values.
    pub(crate) payloads: FinalValues,
}

/// A streaming finaliser: its one producer's frames, and each frame's final values.
pub(crate) struct Stream {
    values: FinalValues,
    pub(crate) stream: StreamState,
}

/// A row finaliser: each producer's stream, and the scope its rows leave in for each
/// (port, scope) they arrive in. Producers number their scopes from their own row groups, so
/// two can send the same scope with different dictionaries; one output stream keeps them
/// apart.
pub(crate) struct Rows {
    ports: Vec<RowPort>,
    scopes: HashMap<(usize, u32), u32>,
    /// Bytes the decoders of ended ports copied.
    copied: u64,
}

enum RowPort {
    /// Nothing has arrived.
    Waiting,
    /// Its decoder, with the producer's dictionaries.
    Reading(RowBatchWcsIngress),
    /// Its dictionaries are gone.
    Ended,
}

pub(crate) enum Input {
    /// Boxed: a reducer is many times a stream's state.
    Merge(Box<Merge>),
    Stream(Stream),
    Rows(Rows),
}

pub(crate) struct FinaliseTask {
    pub(crate) input: Input,
    pub(crate) tail: Tail,
    /// The tail's end is queued: nothing more is read.
    pub(crate) ended: bool,
}

/// A threaded native host moves a task between threads (`docs/native-host.md`, section 7).
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<FinaliseTask>();
};

impl FinaliseTask {
    /// Open `program`, a finaliser of one input port per producer, on a host whose group
    /// target is shared by `budget_share` tasks, its output slots `slot_bytes` each.
    pub(crate) fn open(
        program: &FinaliseProgram,
        input_ports: u32,
        budget_share: u32,
        slot_bytes: usize,
    ) -> WcolResult<Self> {
        if program.producer_count != input_ports {
            return Err(WcolError::msg(format!(
                "finaliser reads {} producers but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        let streamed = program.input == FinaliseInput::Stream;
        let mut tail = Tail::open(&program.steps, streamed, slot_bytes)?;
        let input = match program.input {
            FinaliseInput::Merge {
                spill_target,
                partition,
            } => {
                let config = config(program, spill_target, budget_share)?;
                let payloads = FinalValues::new(config.schema.output().clone());
                let reduce = ReduceTask::new(config, partition)?;
                Input::Merge(Box::new(Merge { reduce, payloads }))
            }
            FinaliseInput::Stream => {
                let schema = schema(&program.group_by, &program.aggregates, &program.catalog)
                    .map_err(FinaliseError::Unsupported)?;
                if schema.pairs() {
                    return Err(FinaliseError::StreamOfPairs.into());
                }
                Input::Stream(Stream {
                    values: FinalValues::new(schema),
                    stream: StreamState::new(vec![0; MAX_FRAME].into_boxed_slice()),
                })
            }
            FinaliseInput::Rows => Input::Rows(Rows {
                ports: (0..input_ports).map(|_| RowPort::Waiting).collect(),
                scopes: HashMap::new(),
                copied: 0,
            }),
        };
        // Rows from no producers have all arrived: a late read that picked none still writes
        // its empty answer.
        let ended = matches!(input, Input::Rows(_)) && input_ports == 0;
        if ended {
            tail.end()?;
        }
        Ok(Self { input, tail, ended })
    }

    /// Every byte is in the output slots.
    pub(crate) fn finished(&self) -> bool {
        self.ended && self.tail.sink.pending_port().is_none()
    }
}

/// Write into `values` the groups of the partial frames of `bytes`, whole WCS1 frames a merge's
/// reducer output, read where they lie.
pub(crate) fn keep_partials(values: &mut FinalValues, bytes: &[u8]) -> Result<(), FinaliseError> {
    for frame in stream::split(bytes) {
        let (frame, whole) =
            frame.map_err(|e| FinaliseError::Reducer(format!("a reducer's frames: {e:?}")))?;
        if frame.kind == stream::FrameKind::Partial {
            values
                .push(&whole[HEADER_BYTES..])
                .map_err(FinaliseError::Values)?;
        }
    }
    Ok(())
}

impl Merge {
    /// The reducer has finished: its groups' final values, and the end, go to `tail`.
    pub(crate) fn finish(&mut self, tail: &mut Tail) -> Result<(), FinaliseError> {
        let batch = self.payloads.take().map_err(FinaliseError::Values)?;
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
                    self.values.push(payload).map_err(FinaliseError::Values)?;
                    tail.push(self.values.take().map_err(FinaliseError::Values)?)?;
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

impl Rows {
    /// Decode `bytes`, the next of `port`'s stream, its rows to `tail`.
    pub(crate) fn feed(
        &mut self,
        port: usize,
        bytes: &[u8],
        tail: &mut Tail,
    ) -> Result<(), FinaliseError> {
        let Self { ports, scopes, .. } = self;
        let state = &mut ports[port];
        if matches!(state, RowPort::Waiting) {
            *state = RowPort::Reading(RowBatchWcsIngress::new());
        }
        let RowPort::Reading(ingress) = state else {
            return Err(FinaliseError::Stream("row frames after their end".into()));
        };
        let fed = ingress
            .feed(bytes)
            .map_err(|e| FinaliseError::Stream(e.as_str().to_string()))?;
        if fed != bytes.len() {
            return Err(FinaliseError::Stream("row frames after their end".into()));
        }
        for mut rows in ingress.take_batches() {
            let next = u32::try_from(scopes.len())
                .map_err(|_| FinaliseError::Stream("more scopes than a u32 holds".into()))?;
            rows.rescope(*scopes.entry((port, rows.dict_scope())).or_insert(next));
            tail.push(rows)?;
        }
        Ok(())
    }

    /// Bytes the ports' decoders copied from their input slots.
    pub(crate) fn copied(&self) -> u64 {
        let reading = self.ports.iter().map(|port| match port {
            RowPort::Reading(ingress) => ingress.copied(),
            RowPort::Waiting | RowPort::Ended => 0,
        });
        self.copied + reading.sum::<u64>()
    }

    /// `port`'s stream has ended: after its end frame, or with nothing at all, as a range no
    /// row reaches sends. Once every stream has, so has the tail: whether it has.
    pub(crate) fn end(&mut self, port: usize, tail: &mut Tail) -> Result<bool, FinaliseError> {
        let state = std::mem::replace(&mut self.ports[port], RowPort::Ended);
        match state {
            RowPort::Waiting => {}
            RowPort::Reading(ingress) if ingress.stream_complete() => {
                self.copied += ingress.copied();
            }
            RowPort::Reading(_) | RowPort::Ended => {
                return Err(FinaliseError::Stream(
                    "row frames ended without their end".into(),
                ));
            }
        }
        if self.ports.iter().all(|port| matches!(port, RowPort::Ended)) {
            tail.end()?;
            return Ok(true);
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
