//! What a task asks of its host besides its ports, as values: a spill run's put, commit and
//! read, and a growth. Only a host across the Wasm boundary is told them as bytes
//! (`crate::ffi::pool`).
//! A reducer's runs are its own (`wcol-aggregate/src/spill.rs`); a task that keeps rows writes
//! its runs with `tasks::row_spill`.

#[cfg(feature = "native")]
use std::ops::{Deref, DerefMut, Range};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// A host's answer to what a task waited on it for. It says what it answers, so a run's
/// operation done is never taken for a growth granted while its bytes are still lent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostAnswer {
    Growth(Grant),
    Run(RunOutcome),
}

/// The answer to a growth ([`HostOp::Grow`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    Refused,
    Granted,
}

impl Grant {
    /// A host's `ok` to a growth.
    pub fn of(ok: bool) -> Self {
        match ok {
            true => Self::Granted,
            false => Self::Refused,
        }
    }
}

/// A task's own block, moved out of its session to the I/O that writes a run's part from it or
/// reads into it: it is the bytes that the I/O is of.
#[cfg(feature = "native")]
#[derive(Clone, Debug)]
pub struct RunBlock {
    block: Vec<u8>,
    at: Range<usize>,
}

#[cfg(feature = "native")]
impl RunBlock {
    /// The bytes `at` of `block`: `None` if it has not all of them.
    pub fn new(block: Vec<u8>, at: Range<usize>) -> Option<Self> {
        block.get(at.clone())?;
        Some(Self { block, at })
    }

    pub(crate) fn into_block(self) -> Vec<u8> {
        self.block
    }
}

#[cfg(feature = "native")]
impl Deref for RunBlock {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.block[self.at.clone()]
    }
}

#[cfg(feature = "native")]
impl DerefMut for RunBlock {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.block[self.at.clone()]
    }
}

/// The answer to a run's put, commit or read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunOutcome {
    Failed,
    Done,
}

impl HostAnswer {
    /// A host's `ok` to a growth.
    pub fn growth(ok: bool) -> Self {
        Self::Growth(Grant::of(ok))
    }

    /// A host's `ok` to a run's operation.
    pub fn run(ok: bool) -> Self {
        Self::Run(match ok {
            true => RunOutcome::Done,
            false => RunOutcome::Failed,
        })
    }
}

/// What a growth asks for: `extra_bytes` kept by the task until it ends, and
/// `temporary_bytes` held only while the growth runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrowPlan {
    pub extra_bytes: u64,
    pub temporary_bytes: u64,
    /// The room is for rows the task spills if it is refused, so its host keeps some back from
    /// it for the tasks a refusal fails. A table's growth, which its share bounds, is not this.
    pub or_spill_rows: bool,
}

impl GrowPlan {
    /// Both, as one reservation.
    pub fn bytes(self) -> u64 {
        self.extra_bytes.saturating_add(self.temporary_bytes)
    }
}

/// The least a [`Room`] grows by, so a task keeping many rows asks its host once in a while,
/// not once a row.
const ROOM_STEP: u64 = 64 << 10;

/// What a task may keep past its step that its host grants as it grows ([`HostOp::Grow`]),
/// as a reducer's table grows: a top-k's kept rows, a rows output's batch of text, or the rows
/// a row finaliser's sort or join holds and the dictionaries its ports keep. When a growth is
/// refused, a window's rows and a join task's spill
/// ([`RowSpill`](crate::tasks::row_spill::RowSpill)). The others have nowhere to spill, so a
/// refusal fails the task: memory stays bounded and counted, but a run may be refused while
/// it runs, not only before it opens.
#[derive(Debug)]
pub(crate) struct Room {
    /// What the task may keep: its floor's part, and each growth granted.
    bytes: u64,
    /// The growth asked for and its encoded plan, until the host answers.
    asking: Option<(u64, Vec<u8>)>,
}

impl Room {
    /// The room its floor gives a task: `bytes`.
    pub(crate) fn new(bytes: usize) -> Self {
        Self {
            bytes: bytes as u64,
            asking: None,
        }
    }

    /// What the task may keep: `usize::MAX` past what an address holds.
    pub(crate) fn bytes(&self) -> usize {
        usize::try_from(self.bytes).unwrap_or(usize::MAX)
    }

    /// Ask the host for room to keep `needs` bytes, and at least [`ROOM_STEP`] more. Extra:
    /// the task keeps it until it ends.
    pub(crate) fn ask(&mut self, needs: usize) {
        self.ask_for(needs, 0, false);
    }

    /// [`Self::ask`], for a buffer of `moved` bytes that is held until its grown one has its
    /// bytes.
    pub(crate) fn ask_to_move(&mut self, needs: usize, moved: usize) {
        self.ask_for(needs, moved, false);
    }

    /// [`Self::ask_to_move`], for rows the task spills if it is refused.
    pub(crate) fn ask_or_spill(&mut self, needs: usize, moved: usize) {
        self.ask_for(needs, moved, true);
    }

    fn ask_for(&mut self, needs: usize, moved: usize, or_spill_rows: bool) {
        let extra = (needs as u64)
            .saturating_sub(self.bytes)
            .max(ROOM_STEP)
            .next_multiple_of(ROOM_STEP);
        let plan = GrowPlan {
            extra_bytes: extra,
            temporary_bytes: moved as u64,
            or_spill_rows,
        };
        self.asking = Some((extra, encode_grow(plan)));
    }

    /// The growth the host has yet to answer, encoded ([`decode_grow`]).
    pub(crate) fn asking(&self) -> Option<&[u8]> {
        self.asking.as_ref().map(|(_, plan)| plan.as_slice())
    }

    /// The host granted the growth asked for, or refused it: an error, for a task whose rows
    /// have nowhere to go.
    pub(crate) fn answer(&mut self, grant: Grant) -> WcolResult<()> {
        let (extra, _) = self
            .asking
            .take()
            .ok_or("a growth answered with none asked for")?;
        if grant == Grant::Refused {
            return Err(WcolError::new(
                ErrorClass::Refused,
                format!(
                    "the host's memory budget refused {extra} bytes more, past the {} this task keeps",
                    self.bytes
                ),
            ));
        }
        self.bytes = self.bytes.saturating_add(extra);
        Ok(())
    }
}

pub fn encode_grow(plan: GrowPlan) -> Vec<u8> {
    [plan.extra_bytes, plan.temporary_bytes]
        .iter()
        .flat_map(|n| n.to_le_bytes())
        .chain([u8::from(plan.or_spill_rows)])
        .collect()
}

pub fn decode_grow(payload: &[u8]) -> WcolResult<GrowPlan> {
    let word = |at: usize| {
        payload
            .get(at..at + 8)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_le_bytes)
    };
    match (word(0), word(8), payload.get(16..)) {
        (Some(extra_bytes), Some(temporary_bytes), Some(&[or_spill_rows @ (0 | 1)])) => {
            Ok(GrowPlan {
                extra_bytes,
                temporary_bytes,
                or_spill_rows: or_spill_rows == 1,
            })
        }
        _ => Err(format!("a growth plan of {} bytes, not 17", payload.len()).into()),
    }
}

/// Bytes in every part of a run but its last. R2 needs at least 5 MiB per non-final part and
/// equal sizes for all of them; the smallest legal part keeps the least run in Wasm memory.
pub const RUN_PART_BYTES: usize = 5 * 1024 * 1024;

/// How the host stores a run's parts, which it says when it opens a session: each host is one
/// or the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunParts {
    /// Every part but the last exactly this many bytes, as R2's multipart uploads take them
    /// ([`RUN_PART_BYTES`]): the reducer's writes collect in a buffer of one part.
    Equal(usize),
    /// Parts of any size, as a file's extents take them: each write is a part, put from where
    /// it lies in the reducer's own block, with no buffer.
    Any,
}

impl RunParts {
    /// The part buffer a reducer's spill holds once it spills.
    pub fn buffer_bytes(self) -> usize {
        match self {
            RunParts::Equal(bytes) => bytes,
            RunParts::Any => 0,
        }
    }
}

/// A spill run of a task, by its number: from 0, in the order the task writes them, each sealed
/// before the next is begun. A run that a reducer keeps in memory whole has a number too, which no
/// host hears of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Run(pub u64);

/// What a task waits on its host for, which the host answers ([`HostAnswer`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostOp {
    /// Memory for the task to grow past its floor (`docs/native-host.md` section 6): granted, it
    /// grows; refused, it spills instead if it can ([`Room`]).
    Grow(GrowPlan),
    Put(RunPut),
    /// The run whose last part was put is whole: from here on it may be read.
    Commit,
    Read(RunRead),
}

/// One part of a run. A run that fits in one part is a single put on R2; a longer one is a
/// multipart upload the host opens at part 1 and completes at the last part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunPut {
    pub run: Run,
    /// 1-based, as R2 numbers multipart parts.
    pub part: u32,
    pub last: bool,
    /// Bytes in this part.
    pub byte_length: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunRead {
    pub run: Run,
    /// Where the bytes the task reads in order from `offset` end, its segment's end: a host
    /// reads ahead no further.
    pub until: u64,
    pub offset: u64,
    pub length: u32,
}
