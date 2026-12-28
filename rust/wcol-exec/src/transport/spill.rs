//! What a task asks of its host besides its ports: the op codes of a spill run's put, commit
//! and read and of a growth, the run-open payloads of a put and a read, and a growth's bytes.
//! A reducer's runs are its own (`wcol-aggregate/src/spill.rs`); a task that keeps rows writes
//! its runs with `tasks::row_spill`.

#[cfg(feature = "native")]
use std::ops::{Deref, DerefMut, Range};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::program::codec::take;

pub const SPILL_OP_RUN_PUT: u8 = 5;
pub const SPILL_OP_RUN_COMMIT: u8 = 6;
pub const SPILL_OP_RUN_READ: u8 = 7;
/// Memory for a task to grow past its floor (`docs/native-host.md` section 6), [`GrowPlan`]'s
/// bytes: completed `ok`, it is granted and the task grows; not `ok`, it is refused, and the
/// task spills instead if it can ([`Room`]).
pub const SPILL_OP_GROW: u8 = 8;

/// A host's answer to what a task waited on it for. It says what it answers, so a run's
/// operation done is never taken for a growth granted while its bytes are still lent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostAnswer {
    Growth(Grant),
    Run(RunOutcome),
}

/// The answer to a growth ([`SPILL_OP_GROW`]).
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

/// What a task may keep past its step that its host grants as it grows ([`SPILL_OP_GROW`]),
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

/// The spill session of the hash reducer for `partition`: its runs' keys are its own.
pub fn reducer_spill_session(partition: u32) -> u64 {
    u64::from(partition) + 1
}

/// A run's object key: under `wcol-spill/`, which the host sweeps when the task ends, and
/// within its reducer's [`reducer_spill_session`].
pub fn run_object_key(session: u64, run: u64) -> String {
    format!("wcol-spill/{session:016x}/run-{run:06}.bin")
}

/// One part of a run upload. A run that fits in one part is a single put; a longer one is a
/// multipart upload the host opens at part 1 and completes at the last part.
#[derive(Clone, Debug)]
pub struct RunPutPlan {
    pub object_key: String,
    /// 1-based, as R2 numbers multipart parts.
    pub part: u32,
    pub last: bool,
    /// Bytes in this part.
    pub byte_length: u64,
}

const RUN_PUT_TRAILER: usize = 4 + 1 + 8;

#[derive(Clone, Debug)]
pub struct RunReadPlan {
    pub object_key: String,
    /// Where the bytes the reducer reads in order from `offset` end, its segment's end: a host
    /// reads ahead no further.
    pub until: u64,
    pub offset: u64,
    pub length: u32,
}

pub fn decode_run_put_open(payload: &[u8]) -> WcolResult<RunPutPlan> {
    let (key_len, cur) = Some(payload)
        .filter(|open| open.len() >= 4 + RUN_PUT_TRAILER)
        .and_then(<[u8]>::split_first_chunk)
        .ok_or("run put open payload truncated")?;
    let (key, mut cur) = cur
        .split_at_checked(u32::from_le_bytes(*key_len) as usize)
        .ok_or("run put key truncated")?;
    let object_key = std::str::from_utf8(key)
        .map_err(|_| "run put key not utf-8")?
        .to_string();
    let plan = || {
        Some(RunPutPlan {
            object_key,
            part: u32::from_le_bytes(take(&mut cur)?),
            last: take(&mut cur)? != [0],
            byte_length: u64::from_le_bytes(take(&mut cur)?),
        })
    };
    Ok(plan().ok_or("run put trailer truncated")?)
}

pub fn encode_run_put_open(plan: &RunPutPlan) -> WcolResult<Vec<u8>> {
    let key = plan.object_key.as_bytes();
    if key.len() > u32::MAX as usize {
        return Err("run put key too long".into());
    }
    let mut out = Vec::with_capacity(4 + key.len() + RUN_PUT_TRAILER);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&plan.part.to_le_bytes());
    out.push(u8::from(plan.last));
    out.extend_from_slice(&plan.byte_length.to_le_bytes());
    Ok(out)
}

pub fn decode_run_read_open(payload: &[u8]) -> WcolResult<RunReadPlan> {
    let (key_len, cur) = Some(payload)
        .filter(|open| open.len() >= 20)
        .and_then(<[u8]>::split_first_chunk)
        .ok_or("run read open payload truncated")?;
    let (key, mut cur) = cur
        .split_at_checked(u32::from_le_bytes(*key_len) as usize)
        .ok_or("run read key truncated")?;
    let object_key = std::str::from_utf8(key)
        .map_err(|_| "run read key not utf-8")?
        .to_string();
    let plan = || {
        Some(RunReadPlan {
            object_key,
            until: u64::from_le_bytes(take(&mut cur)?),
            offset: u64::from_le_bytes(take(&mut cur)?),
            length: u32::from_le_bytes(take(&mut cur)?),
        })
    };
    Ok(plan().ok_or("run read trailer truncated")?)
}

pub fn encode_run_read_open(plan: &RunReadPlan) -> WcolResult<Vec<u8>> {
    let key = plan.object_key.as_bytes();
    if key.len() > u32::MAX as usize {
        return Err("run read key too long".into());
    }
    let mut out = Vec::with_capacity(4 + key.len() + 20);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&plan.until.to_le_bytes());
    out.extend_from_slice(&plan.offset.to_le_bytes());
    out.extend_from_slice(&plan.length.to_le_bytes());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run's open that is cut short says where, as the same failure every time.
    #[test]
    fn a_run_open_cut_short_says_where() {
        let failed = |why: WcolError| (why.class(), why.as_str().to_string());
        let bug = |why: &str| Some((ErrorClass::Bug, why.to_string()));
        let key = "runs/7";
        let put = RunPutPlan {
            object_key: key.into(),
            part: 3,
            last: true,
            byte_length: 1 << 40,
        };
        let wire = encode_run_put_open(&put).unwrap();
        let decoded = |wire: &[u8]| {
            decode_run_put_open(wire)
                .map(|plan| {
                    let RunPutPlan {
                        object_key,
                        part,
                        last,
                        byte_length,
                    } = plan;
                    (object_key, part, last, byte_length)
                })
                .map_err(failed)
        };
        assert_eq!(decoded(&wire), Ok((key.into(), 3, true, 1 << 40)));
        for end in 0..wire.len() {
            let why = match end < 4 + RUN_PUT_TRAILER {
                true => "run put open payload truncated",
                false => "run put trailer truncated",
            };
            assert_eq!(decoded(&wire[..end]).err(), bug(why));
        }
        let mut long_key = wire.clone();
        long_key[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decoded(&long_key).err(), bug("run put key truncated"));
        let mut not_text = wire.clone();
        not_text[4] = 0xff;
        assert_eq!(decoded(&not_text).err(), bug("run put key not utf-8"));

        let read = RunReadPlan {
            object_key: key.into(),
            until: 1 << 33,
            offset: 12345,
            length: 4096,
        };
        let wire = encode_run_read_open(&read).unwrap();
        let decoded = |wire: &[u8]| {
            decode_run_read_open(wire)
                .map(|plan| (plan.object_key, plan.until, plan.offset, plan.length))
                .map_err(failed)
        };
        assert_eq!(decoded(&wire), Ok((key.into(), 1 << 33, 12345, 4096)));
        for end in 0..wire.len() {
            let why = match end < 20 {
                true => "run read open payload truncated",
                false => "run read trailer truncated",
            };
            assert_eq!(decoded(&wire[..end]).err(), bug(why));
        }
        let mut long_key = wire.clone();
        long_key[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decoded(&long_key).err(), bug("run read key truncated"));
        let mut not_text = wire.clone();
        not_text[4] = 0xff;
        assert_eq!(decoded(&not_text).err(), bug("run read key not utf-8"));
    }

    /// The bytes of an op's plan: a host may be of another build than the engine.
    #[test]
    fn an_op_s_bytes_are_these() {
        let put = RunPutPlan {
            object_key: run_object_key(26, 1_234_567),
            part: 3,
            last: true,
            byte_length: 1 << 40,
        };
        let mut wire = b"\x2b\0\0\0wcol-spill/000000000000001a/run-1234567.bin".to_vec();
        wire.extend(b"\x03\0\0\0\x01\0\0\0\0\0\x01\0\0");
        assert_eq!(encode_run_put_open(&put).unwrap(), wire);
        let read = RunReadPlan {
            object_key: run_object_key(0, 7),
            until: 1 << 33,
            offset: 4096,
            length: 1000,
        };
        let mut wire = b"\x2a\0\0\0wcol-spill/0000000000000000/run-000007.bin".to_vec();
        wire.extend(b"\0\0\0\0\x02\0\0\0\0\x10\0\0\0\0\0\0\xe8\x03\0\0");
        assert_eq!(encode_run_read_open(&read).unwrap(), wire);
        let grow = GrowPlan {
            extra_bytes: 1 << 16,
            temporary_bytes: 4096,
            or_spill_rows: true,
        };
        let wire = b"\0\0\x01\0\0\0\0\0\0\x10\0\0\0\0\0\0\x01";
        assert_eq!(encode_grow(grow), wire);
    }
}
