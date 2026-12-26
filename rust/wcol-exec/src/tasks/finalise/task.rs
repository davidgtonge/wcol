//! The finaliser task (`Driver::Finalise`, `wcol-aggregate/docs/one-host.md`, stage 4): the
//! groups of its producers' frames, their [final values](super::values), and the
//! [row tail](super::tail), whose rows or Parquet bytes leave on output port 0. Its input
//! ([`FinaliseInput`]) is one of three:
//!
//! - **Merge**: a reducer merges the producers' frames, then its output's values, in the
//!   plan's order and no more than its limit keeps, go to the tail. Its table is sized to the
//!   planned group target as a reducer's is, and past it the task spills as a reducer does,
//!   the coordinator serving the runs. A host that cannot serve spill refuses the first
//!   operation, which fails the task.
//! - **Stream**: one reducer's final groups, the values of those HAVING keeps sent as each frame
//!   lands. No table, so no bound on the input.
//! - **Rows**: each producer's row frames, decoded with that producer's dictionaries, each
//!   slot's rows sent as it lands, or its frames passed on whole where the tail changes no row
//!   ([`Tail::passes_on`]). A sort holds them all, and so do a window and a late read's
//!   join. Refused room for them, a window's spill by partition ([`RowSpill`]), and the others
//!   fail the task. With no producers the tail ends as the task opens.

use wcol_aggregate::frame;
use wcol_aggregate::stream;
use wcol_aggregate::stream::{FrameKind, StreamError, StreamState};
use wcol_aggregate::{Config, ConfigError, Limit};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use super::coordinator::CoordinatorStep;
use super::tail::{split_keys, Sees, Tail};
use super::values;
use super::values::{FinalValues, GroupOrder, ValuesError};
use super::{FinaliseInput, FinaliseProgram};
use crate::tasks::reduce;
use crate::tasks::reduce::program::SpillTarget;
use crate::tasks::reduce::{schema, sized_config, Output, ReduceTask, Unsupported};
use crate::tasks::row_sink::{parquet_sink_bytes, SINK_BYTES};
use crate::tasks::row_spill::{self, RowSpill};
use crate::transport::port_budget::Slots;
use crate::transport::spill::{HostAnswer, Room, RunParts};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinaliseError {
    /// The program's schema, or a table of its size, that the reducer rejects.
    Unsupported(Unsupported),
    /// A streaming finaliser of COUNT(DISTINCT) pairs, which only a merge folds.
    StreamOfPairs,
    /// A streaming finaliser that sorts, limits or joins rows by id: it sees a frame's groups
    /// at a time.
    StreamSortsOrLimits,
    /// A streaming finaliser's producer's stream that is not whole WCS1 frames.
    Stream(StreamError),
    /// A streaming finaliser's producer sent row frames, or a dictionary for them.
    UnexpectedFrame(FrameKind),
    /// A row finaliser's producer's row frames that are not whole, or do not decode.
    Rows(WcolError),
    Values(ValuesError),
    /// A tail step or its sink failed.
    Tail(WcolError),
}

impl FinaliseError {
    /// A tail step's failure, a bare message a bug, or its sink's, with its class.
    pub(crate) fn tail(why: impl Into<WcolError>) -> Self {
        Self::Tail(why.into())
    }
}

impl From<FinaliseError> for WcolError {
    fn from(e: FinaliseError) -> Self {
        let class = match e {
            FinaliseError::Rows(why)
            | FinaliseError::Tail(why)
            | FinaliseError::Values(ValuesError::Batch(why)) => return why.context("finaliser"),
            FinaliseError::Unsupported(ref why) => why.class(),
            FinaliseError::Stream(ref why) => reduce::stream_class(why),
            FinaliseError::Values(ValuesError::Aggregate(ref why)) => reduce::aggregate_class(why),
            FinaliseError::StreamOfPairs
            | FinaliseError::StreamSortsOrLimits
            | FinaliseError::UnexpectedFrame(_)
            | FinaliseError::Values(ValuesError::Frame(_)) => ErrorClass::Bug,
        };
        let message = match e {
            FinaliseError::Values(ValuesError::Aggregate(
                wcol_aggregate::agg::AggError::Overflow,
            )) => {
                format!("finaliser: {}", reduce::COMPUTED_OVERFLOWS)
            }
            _ => format!("finaliser: {e:?}"),
        };
        WcolError::new(class, message)
    }
}

/// The reducer config of a merging finaliser of `program` and `spill_target`, on a host whose group
/// target is shared by `budget_share` tasks: a reducer's ([`sized_config`]) with its input's
/// HAVING and no LIMIT or rank, as its final values sort and limit.
pub fn config(
    program: &FinaliseProgram,
    spill_target: SpillTarget,
    budget_share: u32,
) -> Result<Config, FinaliseError> {
    let schema = schema(&program.group_by, &program.aggregates, &program.catalog)
        .map_err(FinaliseError::Unsupported)?;
    let inputs = program.producer_count as usize;
    let having = match program.input {
        FinaliseInput::Merge { having, .. } => having,
        FinaliseInput::Stream | FinaliseInput::Rows => None,
    };
    let limit = Limit {
        having,
        ..Limit::default()
    };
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
/// its pool's slots, one per input and one output: a merge's as a reducer's on a host whose
/// runs take `parts` ([`reduce::task_bytes`]) and one frame's final values
/// ([`values::frame_bytes`]), all a merge with no sort holds of them, and its Parquet sink
/// ([`merge_sink_bytes`]); a stream's the slots, as each frame is read where it lies in its
/// slot; rows' the slots, the rows they decode ([`rows_held_bytes`]) and, where those may spill,
/// what that takes ([`spill_floor`]); and a stream's or rows' sink ([`sink_held_bytes`]). A host whose slots cut frames adds up to a frame a port:
/// the carry allocated the first time a slot's end cuts one. Native slots hold whole frames.
/// A merge's client JSON text allocates on top of this. The final values of a merge that sorts
/// hold groups past a frame: under a limit, room for them but for their text is in the floor
/// ([`values::sort_room`]); their text, and every group a sort without a limit holds, grow
/// that room by grants ([`Merge::offer`]). A stream's final values are bounded by a frame.
pub fn task_bytes(
    program: &FinaliseProgram,
    budget_share: u32,
    slots: Slots,
    parts: RunParts,
) -> Result<usize, FinaliseError> {
    let too_large = FinaliseError::Unsupported(Unsupported::Config(ConfigError::TooLarge));
    match program.input {
        FinaliseInput::Merge { spill_target, .. } => {
            let config = config(program, spill_target, budget_share)?;
            let (schema, computed) = (config.schema.output(), program.computed.len());
            let (order, _) = GroupOrder::split(&program.steps).map_err(FinaliseError::tail)?;
            let values = values::sort_room(schema, computed, &order)
                .and_then(|room| room.checked_add(values::frame_bytes(schema, computed)))
                .ok_or(too_large.clone())?;
            reduce::task_bytes(&config, slots, parts)
                .map_err(|e| FinaliseError::Unsupported(Unsupported::Config(e)))?
                .checked_add(values)
                .and_then(|bytes| bytes.checked_add(merge_sink_bytes(program, values)?))
                .ok_or(too_large)
        }
        FinaliseInput::Stream | FinaliseInput::Rows => {
            let held = match program.input {
                FinaliseInput::Rows => rows_held_bytes(slots)
                    .and_then(|bytes| bytes.checked_add(spill_floor(&split_keys(&program.steps)))),
                _ => Some(0),
            };
            slots
                .input
                .checked_mul(program.producer_count as usize)
                .and_then(|bytes| bytes.checked_add(slots.output)?.checked_add(held?))
                .and_then(|bytes| bytes.checked_add(sink_held_bytes(program, slots)?))
                .ok_or(too_large)
        }
    }
}

/// What a rows finaliser holds besides its slots that its program bounds: the rows of the one
/// slot it reads at a time, decoded ([`Slots::decoded_input`]) and copied once by a step, and its
/// sink's state. Its rows go to port 0 before it reads the next slot. The rows a sort, a window
/// or a late read's join holds until the end, past those, and the dictionaries its ports keep
/// for rows to come grow its room by grants ([`Rows`]), as its program carries neither the
/// rows' width (its catalog is empty) nor its producers' dictionaries.
fn rows_held_bytes(slots: Slots) -> Option<usize> {
    slots
        .decoded_input()?
        .checked_mul(2)?
        .checked_add(SINK_BYTES)
}

/// What a finaliser of `program` needs past its floor for a run of the rows it may spill, or
/// nothing if it spills none.
pub fn run_bytes(program: &FinaliseProgram) -> usize {
    match program.input {
        FinaliseInput::Rows if !split_keys(&program.steps).is_empty() => row_spill::RUN_BYTES,
        FinaliseInput::Rows | FinaliseInput::Stream | FinaliseInput::Merge { .. } => 0,
    }
}

/// What the floor of a task whose rows `keys` part holds for spilling them.
fn spill_floor(keys: &[u32]) -> usize {
    match keys {
        [] => 0,
        _ => row_spill::FLOOR_BYTES,
    }
}

/// What a merge's Parquet sink holds past [`SINK_BYTES`], given batches of its final values,
/// at most `values` bytes each ([`parquet_sink_bytes`]): it holds its rows until a row group
/// is full, which the merge's table does not bound.
fn merge_sink_bytes(program: &FinaliseProgram, values: usize) -> Option<usize> {
    let parquet = program.steps.iter().find_map(|step| match step {
        CoordinatorStep::Parquet { format, .. } => Some(*format),
        _ => None,
    });
    parquet.map_or(Some(0), |format| parquet_sink_bytes(format, values))
}

/// What a stream's or rows' sink holds past [`SINK_BYTES`]: a Parquet sink's held rows, given
/// batches of a slot's rows decoded ([`parquet_sink_bytes`]), and client JSON's printed text
/// ([`JSON_TEXT_SLOTS`]).
fn sink_held_bytes(program: &FinaliseProgram, slots: Slots) -> Option<usize> {
    program
        .steps
        .iter()
        .try_fold(0usize, |bytes, step| match step {
            CoordinatorStep::Parquet { format, .. } => {
                bytes.checked_add(parquet_sink_bytes(*format, slots.decoded_input()?)?)
            }
            #[cfg(feature = "coordinator")]
            CoordinatorStep::Json { .. } => {
                bytes.checked_add(slots.output.checked_mul(JSON_TEXT_SLOTS)?)
            }
            _ => Some(bytes),
        })
}

/// Client JSON's text, in output slots: each write prints rows until the text fills the slot
/// it goes to, so it reaches a slot and a row past it, and its room doubles once past a slot.
/// A row longer than a slot takes more: no bound here holds it.
#[cfg(feature = "coordinator")]
const JSON_TEXT_SLOTS: usize = 2;

/// A merging finaliser: its reducer, and the groups of its output its order keeps.
pub(crate) struct Merge {
    pub(crate) reduce: ReduceTask,
    /// The groups of the reducer's output frames so far, as final values.
    pub(crate) values: FinalValues,
    /// Room for what the groups `values` hold past a frame take: what its floor holds for a
    /// sort under a limit ([`values::sort_room`]), and what its host grants past that.
    pub(crate) room: Room,
}

/// A streaming finaliser: its one producer's frames, and each frame's final values.
pub(crate) struct Stream {
    values: FinalValues,
    pub(crate) stream: StreamState,
}

pub(crate) enum Input {
    /// Boxed: a reducer is many times a stream's state.
    Merge(Box<Merge>),
    /// Boxed: its final values and stream state are many times a row finaliser's.
    Stream(Box<Stream>),
    /// Boxed: its spill's state is many times the others' pointers.
    Rows(Box<Rows>),
}

pub(crate) struct FinaliseTask {
    pub(crate) input: Input,
    pub(crate) tail: Tail,
    /// The tail's end is queued: nothing more is read.
    ended: bool,
}

/// A threaded native host moves a task between threads (`docs/native-host.md`, section 7).
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<FinaliseTask>();
};

impl FinaliseTask {
    /// Open `program`, a finaliser of one input port per producer, on a host whose group
    /// target is shared by `budget_share` tasks, its output slots `slot_bytes` each, and whose
    /// spill runs take `parts`.
    pub(crate) fn open(
        program: &FinaliseProgram,
        input_ports: u32,
        budget_share: u32,
        slot_bytes: usize,
        parts: RunParts,
    ) -> WcolResult<Self> {
        if program.producer_count != input_ports {
            return Err(WcolError::from(format!(
                "finaliser reads {} producers but the pool has {input_ports} input ports",
                program.producer_count
            )));
        }
        // Final values keep the groups HAVING does, and a merge's take its leading sort and
        // limit; the tail runs the rest.
        let (order, steps) = match program.input {
            FinaliseInput::Merge { .. } => {
                GroupOrder::split(&program.steps).map_err(FinaliseError::tail)?
            }
            FinaliseInput::Stream => GroupOrder::of_stream(&program.steps),
            FinaliseInput::Rows => (GroupOrder::KEYS, program.steps.iter().collect()),
        };
        let sees = match program.input {
            FinaliseInput::Stream => Sees::Frames,
            FinaliseInput::Merge { .. } | FinaliseInput::Rows => Sees::Whole,
        };
        let mut tail = Tail::open(&steps, sees, slot_bytes)?;
        let input = match program.input {
            FinaliseInput::Merge {
                spill_target,
                partition,
                ..
            } => {
                if spill_target == SpillTarget::HostShare {
                    return Err(FinaliseError::Unsupported(Unsupported::Unsized).into());
                }
                let config = config(program, spill_target, budget_share)?;
                let schema = config.schema.output().clone();
                let room = values::sort_room(&schema, program.computed.len(), &order).ok_or(
                    FinaliseError::Unsupported(Unsupported::Config(ConfigError::TooLarge)),
                )?;
                let values = FinalValues::new(schema, program.computed.clone(), order)
                    .map_err(FinaliseError::tail)?;
                let reduce = ReduceTask::new(config, partition, parts)?;
                Input::Merge(Box::new(Merge {
                    reduce,
                    values,
                    room: Room::new(room),
                }))
            }
            FinaliseInput::Stream => {
                let schema = schema(&program.group_by, &program.aggregates, &program.catalog)
                    .map_err(FinaliseError::Unsupported)?;
                if schema.pairs() {
                    return Err(FinaliseError::StreamOfPairs.into());
                }
                Input::Stream(Box::new(Stream {
                    values: FinalValues::new(schema, program.computed.clone(), order)
                        .map_err(FinaliseError::tail)?,
                    stream: StreamState::new(Box::default()),
                }))
            }
            FinaliseInput::Rows => {
                let keys = split_keys(&program.steps);
                Input::Rows(Box::new(Rows {
                    ports: (0..input_ports).map(|_| RowPort::Waiting).collect(),
                    room: Room::new(spill_floor(&keys)),
                    spill: Some(keys)
                        .filter(|keys| !keys.is_empty())
                        .map(|keys| RowSpill::new(vec![keys], parts)),
                    scopes: Scopes::default(),
                    next_scope: 0,
                    copied: 0,
                }))
            }
        };
        // Rows from no producers have all arrived: a late read that picked none still writes
        // its empty answer.
        let ended = matches!(input, Input::Rows(_)) && input_ports == 0;
        if ended {
            tail.end_now()?;
        }
        Ok(Self { input, tail, ended })
    }

    /// Every byte is in the output slots.
    pub(crate) fn finished(&self) -> bool {
        self.ended && self.tail.sink.pending_port().is_none()
    }
}

impl Merge {
    /// Offer `groups`, the reducer's next output frame, to `values`: whether they took it,
    /// which they do whole or not at all. Not while `tail` holds rows the host has yet to
    /// write, so the tail holds no more than one take's rows; nor before `room` holds what the
    /// groups `values` hold already may take as the frame lands and as they leave
    /// ([`FinalValues::held_bytes`]), the frame's own share being the floor's: it asks its host
    /// for more first, and the frame waits for the answer ([`Merge::growth`]).
    pub(crate) fn offer(
        values: &mut FinalValues,
        room: &mut Room,
        tail: &mut Tail,
        groups: impl frame::Rows,
    ) -> Result<bool, FinaliseError> {
        if tail.sink.pending_port().is_some() {
            return Ok(false);
        }
        let held = values.held_bytes();
        if held > room.bytes() {
            room.ask(held);
            return Ok(false);
        }
        values.push_groups(groups).map_err(FinaliseError::Values)?;
        send_streamed(values, tail)?;
        Ok(true)
    }

    /// The reducer has finished: the rows its order keeps, and the end, go to `tail`.
    pub(crate) fn finish(&mut self, tail: &mut Tail) -> Result<(), FinaliseError> {
        send_rest(&mut self.values, tail)
    }

    /// The growth it waits on its host for, encoded: room for the groups its values hold. No
    /// reducer op is out then, as the reducer waits for its frame to be taken.
    pub(crate) fn growth(&self) -> Option<&[u8]> {
        self.room.asking()
    }

    /// The host granted the growth asked for, or refused it, which fails the task.
    pub(crate) fn grown(&mut self, answer: HostAnswer) -> Result<(), FinaliseError> {
        self.room.answer(answer).map_err(FinaliseError::tail)
    }
}

/// An order that streams sends each frame's rows to `tail` as the frame lands.
fn send_streamed(values: &mut FinalValues, tail: &mut Tail) -> Result<(), FinaliseError> {
    if values.streams() {
        tail.push(values.take().map_err(FinaliseError::Values)?)?;
    }
    Ok(())
}

/// The last frame has landed: the rows `values` still hold, and the end, go to `tail`.
fn send_rest(values: &mut FinalValues, tail: &mut Tail) -> Result<(), FinaliseError> {
    tail.push(values.take().map_err(FinaliseError::Values)?)?;
    tail.end_now()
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
                match frame.kind {
                    FrameKind::Partial => {
                        let payload = stream::payload(&self.stream, frame);
                        let origin = stream::origin(&self.stream);
                        self.values
                            .push(payload, origin)
                            .map_err(FinaliseError::Values)?;
                        send_streamed(&mut self.values, tail)?;
                    }
                    FrameKind::End => {}
                    kind => return Err(FinaliseError::UnexpectedFrame(kind)),
                }
                stream::consume(&mut self.stream, frame);
                Ok(Streamed::Frame)
            }
            stream::StreamStatus::NeedBytes => Ok(Streamed::NeedBytes),
            stream::StreamStatus::Ended => {
                send_rest(&mut self.values, tail).map(|()| Streamed::Ended)
            }
            stream::StreamStatus::Invalid(e) => Err(FinaliseError::Stream(e)),
        }
    }
}

mod rows;
mod step;
use rows::RowPort;
pub(crate) use rows::{Rows, Scopes};
pub(crate) use step::FinaliseAction;

#[cfg(test)]
mod tests;
