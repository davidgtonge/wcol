//! Rows a task keeps, past the memory its host grants: they go to the host in parts by a hash
//! of some key columns, and once the last has come each part is read back alone. Rows alike on
//! the keys are in one part, so a task whose work on a row needs only those does a part at a
//! time, in a sixteenth of the memory. The rows come on one side, or on two, one after the other,
//! each with keys of its own: a join's build rows, then its probe rows. A part holds both sides'.
//!
//! - **A spill** gathers the rows held ([`GatheredRows`]), orders them by part, each part's as
//!   they came ([`by_part`]), and writes each part as a row stream of its own. It is one run,
//!   through one block, and a part's extents in the runs hold its rows in the order they came.
//! - **A part's first side** is the one whose rows must fit. It is the input's first side, or,
//!   for a task that can work either way round, the smaller of the part's two ([`First`]): so a
//!   key of many rows on one side, which no split parts, needs only the other side's to fit.
//! - **A part that does not fit** is split as it is read back, by the hash's next digit, as the
//!   task's input was by the first ([`Part::splits`]).
//! - **The runs are the host's**, as a reducer's are ([`Spill`]): one operation at a time, and
//!   nothing deleted before the task ends.
//! - **All that changes is one [`State`]**, the parts yet to be read back, and the operation the
//!   host runs.
//!
//! The task holds rows and asks for room as if it had no spill, whose blocks are in its floor
//! ([`FLOOR_BYTES`]). Refused, it spills them ([`RowSpill::start`]) and takes the rest once they
//! are written ([`RowSpill::write`]). When its input has ended, [`RowSpill::next_step`] says what it
//! does, a part at a time, with each part's rows as it did with its input's.

use std::mem;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::wcs_frame::WCS_MAX_FRAME;
use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress};

use crate::kernels::sort::GatheredRows;
use crate::transport::runs::{Next, Spill};
#[cfg(feature = "native")]
use crate::transport::spill::RunBlock;
use crate::transport::spill::{HostAnswer, HostOp, RunOutcome, RunParts};

/// The parts a spill makes: a digit of the hash each.
const PARTS: usize = 1 << DIGIT_BITS;
const DIGIT_BITS: u32 = 4;
/// The most sides rows come on.
const SIDES: usize = 2;
/// The digits of the hash's low half. Its high half may have picked the task, so the rows of
/// one share it.
const DIGITS: u32 = u32::BITS / DIGIT_BITS;

/// Bytes in every write of a run but its last, and in the longest read.
const BLOCK_BYTES: usize = 256 << 10;
const _: () = assert!(BLOCK_BYTES >= WCS_MAX_FRAME, "a block holds any frame");
/// What its blocks take: one going out, one coming in, and the frame its end cut.
const BLOCKS: usize = 2 * BLOCK_BYTES + WCS_MAX_FRAME;
/// What a task that may spill has in its floor for it, so that refused any growth it still can:
/// its blocks, and where the parts of some hundred runs lie.
pub(crate) const FLOOR_BYTES: usize = BLOCKS + (64 << 10);
/// What a run worth its writes and reads takes: a block of rows for each part. A task with room
/// for less spills so often that the list of where its parts lie outgrows its floor.
pub(crate) const RUN_BYTES: usize = PARTS * BLOCK_BYTES;
/// The bytes of rows encoded at a time, and of a block decoded at a time.
const STEP_BYTES: usize = 64 << 10;

/// Which side of a part comes first: its rows must fit, the other's need not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum First {
    /// The input's first.
    Given,
    /// The side of fewer bytes, the input's first of equals.
    Smaller,
}

pub(crate) struct RowSpill {
    /// Each side's columns whose hash picks a row's part.
    keys: Vec<Vec<u32>>,
    first: First,
    /// How many sides the task is done with, of the input or the part whose rows are coming now.
    sides_done: usize,
    host: Spill,
    /// Runs written: the number of the one being written, or the next.
    runs: u64,
    state: State,
    /// The parts yet to be read back, the next last.
    parts: Vec<Part>,
}

/// Where the rows coming now are, once the task has taken them.
enum State {
    /// The task holds them all.
    InMemory(Source),
    /// It holds the last of them. The others went to disk.
    Spilled(Source, Split),
    /// Those it held are going to disk, before it takes more.
    Writing(Source, Split, Box<Writing>),
}

/// Where the rows coming now come from.
enum Source {
    Input,
    Part(Box<Reading>),
}

/// The parts the rows coming now go to.
type Split = Box<[Part; PARTS]>;

/// Rows alike on every digit before `digit`.
#[derive(Debug, PartialEq)]
struct Part {
    /// The digit that splits them.
    digit: u32,
    /// Where each side's lie, in the order they came.
    extents: [Vec<Extent>; SIDES],
    /// Those of each side's rows.
    hashes: [Hashes; SIDES],
}

/// The least and the greatest of some rows' hashes.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Hashes(u64, u64);

/// One row stream in a run.
#[derive(Debug, PartialEq)]
struct Extent {
    run: u64,
    at: u64,
    end: u64,
}

/// Rows in the order a spill writes them.
struct ByPart {
    /// Each row, by part, a part's in the order they came.
    order: Vec<usize>,
    /// Where each part's end in `order`.
    ends: [usize; PARTS],
    hashes: [Hashes; PARTS],
}

/// A run being written.
struct Writing {
    /// The rows ordered by part, and where each part's end.
    rows: GatheredRows,
    ends: [usize; PARTS],
    /// The part being written: its stream, and where that starts in the run.
    part: usize,
    stream: RowBatchWcsEgress,
    start: u64,
    /// Whole frames, the run's bytes up to `end`; the host has taken the first `sent` of them.
    block: Vec<u8>,
    sent: usize,
    end: u64,
}

/// A part being read back.
struct Reading {
    /// Its extents, what is left to read of them, the next last.
    part: Part,
    /// The side that comes first.
    first: usize,
    /// Whether a spill would part its rows.
    splits: bool,
    stream: RowBatchWcsIngress,
    /// Bytes read, of which `decoded` are.
    block: Vec<u8>,
    decoded: usize,
}

/// What a task whose input has ended does next.
pub(crate) enum Step {
    /// Wait for its host to read more of the part being read back. It asks for no room
    /// meanwhile, so that a refusal never comes with a read under way.
    Wait,
    /// Take these rows, of the part being read back.
    Take(Vec<OwnedWcolBatch>),
    /// Hand the rows it holds to [`RowSpill::spill_rest`], where the rest of their part is.
    SpillRest,
    /// Do its work on the rows it holds, a whole part or all there are, then ask for the
    /// [`RowSpill::next_part`].
    Send,
}

/// What a task that keeps rows needs before it reads on.
#[derive(Debug, PartialEq)]
pub(crate) enum Needs {
    Nothing,
    /// Room for this many bytes, or it fails.
    Room(usize),
    /// Room for this many bytes, or it spills the rows it holds.
    RoomOrSpill(usize),
}

/// What a task that keeps rows holds, and the room it has.
#[derive(Clone, Copy)]
pub(crate) struct Holding {
    /// Every byte it holds.
    pub held: usize,
    /// Those of them that are not its rows.
    pub besides: usize,
    pub room: usize,
    /// Whether its rows may spill.
    pub splits: bool,
}

impl Holding {
    /// What the task needs. Where its rows may spill, what cannot must have room first: a
    /// spill needs its blocks and leaves the dictionaries.
    pub(crate) fn needs(self) -> Needs {
        let Self {
            held,
            besides,
            room,
            splits,
        } = self;
        match splits {
            _ if held <= room => Needs::Nothing,
            true if besides <= room => Needs::RoomOrSpill(held),
            true => Needs::Room(besides),
            false => Needs::Room(held),
        }
    }
}

/// The part of a row whose keys hash to `hash`, split by `digit`.
fn part_of(hash: u64, digit: u32) -> usize {
    (hash >> (digit * DIGIT_BITS)) as usize % PARTS
}

/// The rows whose keys hash to `hashes`, split by `digit`.
fn by_part(hashes: &[u64], digit: u32) -> ByPart {
    let mut counts = [0; PARTS];
    let mut ranges = [Hashes::NONE; PARTS];
    for &hash in hashes {
        let part = part_of(hash, digit);
        counts[part] += 1;
        ranges[part] = ranges[part].with(Hashes(hash, hash));
    }
    // Where each part's next row goes, from its start on: its end, once all are placed.
    let mut ends = [0; PARTS];
    for part in 1..PARTS {
        ends[part] = ends[part - 1] + counts[part - 1];
    }
    let mut order = vec![0; hashes.len()];
    for (row, &hash) in hashes.iter().enumerate() {
        let at = &mut ends[part_of(hash, digit)];
        order[*at] = row;
        *at += 1;
    }
    ByPart {
        order,
        ends,
        hashes: ranges,
    }
}

/// The parts to read back, the next last: those with rows of `split`, in order, then `rest`. So
/// a part's own parts go before the ones beside it, and at most a few of each digit wait.
fn queued(mut rest: Vec<Part>, split: Split) -> Vec<Part> {
    let filled = split.into_iter().filter(|part| part.extents() > 0);
    rest.extend(filled.rev());
    rest
}

impl Hashes {
    /// Of no rows.
    const NONE: Self = Self(u64::MAX, 0);

    fn with(self, other: Self) -> Self {
        Self(self.0.min(other.0), self.1.max(other.1))
    }
}

impl Part {
    /// No rows yet, to split by `digit`.
    fn new(digit: u32) -> Self {
        Self {
            digit,
            extents: Default::default(),
            hashes: [Hashes::NONE; SIDES],
        }
    }

    /// The extents it has room for, both sides'.
    fn extents(&self) -> usize {
        self.extents.iter().map(Vec::capacity).sum()
    }

    fn bytes(&self, side: usize) -> u64 {
        let extents = self.extents[side].iter();
        extents.map(|extent| extent.end - extent.at).sum()
    }

    /// Its side that comes first.
    fn first(&self, first: First) -> usize {
        match first {
            First::Given => 0,
            First::Smaller => usize::from(self.bytes(1) < self.bytes(0)),
        }
    }

    /// Whether splitting its rows would part those that must fit: not rows of one hash, nor past
    /// the last digit. Where either side may come first, it is enough that the other's part.
    fn splits(&self, first: First) -> bool {
        let Hashes(least, greatest) = match first {
            First::Given => self.hashes[0],
            First::Smaller => self.hashes[0].with(self.hashes[1]),
        };
        self.digit < DIGITS && least < greatest
    }
}

impl Source {
    /// The digit that splits its rows.
    fn digit(&self) -> u32 {
        match self {
            Self::Input => 0,
            Self::Part(reading) => reading.part.digit,
        }
    }

    /// Whether that would part them. The input's may all have one hash, which only a spill
    /// tells: then its one part does not split.
    fn splits(&self) -> bool {
        match self {
            Self::Input => true,
            Self::Part(reading) => reading.splits,
        }
    }

    /// The side of them that comes first.
    fn first(&self) -> usize {
        match self {
            Self::Input => 0,
            Self::Part(reading) => reading.first,
        }
    }

    fn extents(&self) -> usize {
        match self {
            Self::Input => 0,
            Self::Part(reading) => reading.part.extents(),
        }
    }
}

/// The rows of a task that has just opened.
impl Default for State {
    fn default() -> Self {
        Self::InMemory(Source::Input)
    }
}

impl State {
    fn source(&self) -> &Source {
        match self {
            Self::InMemory(source) | Self::Spilled(source, _) | Self::Writing(source, ..) => source,
        }
    }

    /// Where the rows coming now are read back, if they are.
    fn reading(&mut self) -> Option<&mut Reading> {
        match self {
            Self::InMemory(Source::Part(reading)) | Self::Spilled(Source::Part(reading), _) => {
                Some(reading)
            }
            Self::InMemory(Source::Input) | Self::Spilled(Source::Input, _) | Self::Writing(..) => {
                None
            }
        }
    }

    /// The source of the rows coming now, and the parts any that spilled went to. Not while a
    /// run is being written.
    fn into_source(self) -> WcolResult<(Source, Option<Split>)> {
        match self {
            Self::InMemory(source) => Ok((source, None)),
            Self::Spilled(source, split) => Ok((source, Some(split))),
            Self::Writing(..) => Err("a spill's run is not written yet".into()),
        }
    }
}

impl RowSpill {
    /// Of rows whose parts each side's `keys` pick, on a host whose runs take `parts`.
    pub(crate) fn new(keys: Vec<Vec<u32>>, first: First, parts: RunParts) -> Self {
        assert!((1..=SIDES).contains(&keys.len()), "rows come on some side");
        Self {
            keys,
            first,
            sides_done: 0,
            host: Spill::new(parts),
            runs: 0,
            state: State::default(),
            parts: Vec::new(),
        }
    }

    /// What it may hold besides the rows its task counts: its blocks, and where its parts lie.
    pub(crate) fn held(&self) -> usize {
        let of = |parts: &[Part]| parts.iter().map(Part::extents).sum();
        let split: usize = match &self.state {
            State::InMemory(_) => 0,
            State::Spilled(_, split) | State::Writing(_, split, _) => of(&split[..]),
        };
        let extents = of(&self.parts) + split + self.state.source().extents();
        BLOCKS + extents * size_of::<Extent>()
    }

    /// The side the rows coming now are of. Only a join's come on two.
    pub(crate) fn side(&self) -> usize {
        (self.first_side() + self.sides_done) % SIDES
    }

    /// The side that came first, or comes now, of the input or part the rows coming now are of.
    pub(crate) fn first_side(&self) -> usize {
        self.state.source().first()
    }

    /// Whether it has written any rows: its task then works a part at a time.
    pub(crate) fn any(&self) -> bool {
        self.runs > 0
    }

    /// Whether a spill would part the rows coming now.
    pub(crate) fn splits(&self) -> bool {
        self.state.source().splits()
    }

    /// Spill `held`, rows a scan sent, the last of those coming now to have come. Its task has
    /// room to gather and sort them.
    pub(crate) fn start(&mut self, held: Vec<OwnedWcolBatch>) -> WcolResult<()> {
        let side = self.side();
        let (source, split) = mem::take(&mut self.state).into_source()?;
        let digit = source.digit();
        let mut rows = GatheredRows::gather(held, &[])?;
        let ByPart {
            order,
            ends,
            hashes,
        } = by_part(&rows.hashes(&self.keys[side])?, digit);
        rows.keep(order);
        let mut split =
            split.unwrap_or_else(|| Box::new(std::array::from_fn(|_| Part::new(digit + 1))));
        for (part, hashes) in split.iter_mut().zip(hashes) {
            part.hashes[side] = part.hashes[side].with(hashes);
        }
        self.state = State::Writing(source, split, Box::new(Writing::new(rows, ends)));
        Ok(())
    }

    /// Go on with a run being written: whether there is one.
    pub(crate) fn write(&mut self) -> WcolResult<bool> {
        let side = self.side();
        let State::Writing(_, split, writing) = &mut self.state else {
            return Ok(false);
        };
        if writing.sent == writing.block.len() {
            writing.fill(self.runs, side, split)?;
        }
        if writing.block.is_empty() {
            self.host.seal(self.runs)?;
        } else {
            let rest = &writing.block[writing.sent..];
            writing.sent += self.host.write(self.runs, rest)?;
        }
        Ok(true)
    }

    /// What its task does next, its input ended.
    pub(crate) fn next_step(&mut self) -> WcolResult<Step> {
        let side = self.side();
        if let Some(reading) = self.state.reading() {
            if let Some(step) = reading.next_step(side, &mut self.host)? {
                return Ok(step);
            }
        }
        Ok(match self.state {
            State::InMemory(_) => Step::Send,
            State::Spilled(..) | State::Writing(..) => Step::SpillRest,
        })
    }

    /// The rows coming now have all come, and some spilled: spill `held`, the rest, or with none
    /// left go on ([`Self::next_part`]).
    pub(crate) fn spill_rest(&mut self, held: Vec<OwnedWcolBatch>) -> WcolResult<()> {
        match held.is_empty() {
            true => self.next_part().map(|_| ()),
            false => self.start(held),
        }
    }

    /// The task is done with the rows coming now, or they are all on disk: their next side comes
    /// next, or after their last the next part, if one is left, its first side first.
    pub(crate) fn next_part(&mut self) -> WcolResult<bool> {
        if self.sides_done + 1 < self.keys.len() {
            self.sides_done += 1;
            return Ok(true);
        }
        self.sides_done = 0;
        if let (_, Some(split)) = mem::take(&mut self.state).into_source()? {
            self.parts = queued(mem::take(&mut self.parts), split);
        }
        let Some(part) = self.parts.pop() else {
            return Ok(false);
        };
        self.state = State::InMemory(Source::Part(Box::new(Reading::new(part, self.first))));
        Ok(true)
    }

    /// The runs' operations, for the host to serve.
    pub(crate) fn host(&self) -> &Spill {
        &self.host
    }

    /// The bytes the waiting put uploads.
    pub(crate) fn upload(&self) -> &[u8] {
        self.host.part(match &self.state {
            State::Writing(.., writing) => &writing.block[writing.sent..],
            State::InMemory(_) | State::Spilled(..) => &[],
        })
    }

    /// Where the waiting read's bytes go, if one waits.
    pub(crate) fn read_into(&mut self) -> Option<&mut [u8]> {
        if !matches!(self.host.op(), Some(HostOp::Read(_))) {
            return None;
        }
        self.state.reading().map(|reading| &mut reading.block[..])
    }

    /// Move out the block that the waiting put or read is of, if one waits and the block is not out
    /// already.
    #[cfg(feature = "native")]
    pub(crate) fn lend_block(&mut self) -> Option<RunBlock> {
        let block = self.io_block().filter(|block| !block.is_empty())?;
        let at = 0..block.len();
        RunBlock::new(mem::take(block), at)
    }

    #[cfg(feature = "native")]
    pub(crate) fn give_back_block(&mut self, lent: RunBlock) -> WcolResult<()> {
        let block = self.io_block().filter(|block| block.is_empty());
        *block.ok_or("a block given back that was not lent")? = lent.into_block();
        Ok(())
    }

    /// The block of the waiting put or read: all of it, as a host that takes parts of any size
    /// takes a block at once.
    #[cfg(feature = "native")]
    fn io_block(&mut self) -> Option<&mut Vec<u8>> {
        if !self.host.in_block() {
            return None;
        }
        match &mut self.state {
            State::Writing(.., writing) => Some(&mut writing.block),
            state => state.reading().map(|reading| &mut reading.block),
        }
    }

    /// The host has run the waiting operation.
    pub(crate) fn complete(&mut self, ran: RunOutcome) -> WcolResult<()> {
        match self.host.complete(HostAnswer::Run(ran))? {
            Next::Continue | Next::Host => Ok(()),
            Next::Done => self.ran(),
            Next::Failed | Next::Refused => Err(WcolError::new(
                ErrorClass::Retryable,
                "the host failed an operation on a run of rows",
            )),
        }
    }

    /// Its write, seal or read is done.
    fn ran(&mut self) -> WcolResult<()> {
        self.state = match mem::take(&mut self.state) {
            // Sealed: no byte was left to write.
            State::Writing(source, split, writing) if writing.block.is_empty() => {
                self.runs += 1;
                State::Spilled(source, split)
            }
            State::Writing(source, split, mut writing) => {
                writing.sent = writing.block.len();
                State::Writing(source, split, writing)
            }
            mut state => {
                let reading = state
                    .reading()
                    .ok_or("a run operation no spill asked for")?;
                reading.decoded = 0;
                state
            }
        };
        Ok(())
    }
}

impl Writing {
    fn new(rows: GatheredRows, ends: [usize; PARTS]) -> Self {
        Self {
            rows,
            ends,
            part: 0,
            stream: RowBatchWcsEgress::new(),
            start: 0,
            block: Vec::new(),
            sent: 0,
            end: 0,
        }
    }

    /// Put the next frames of run `run`, of `side`'s rows, in the block, all the host has: as many
    /// whole ones as fit, and none once every row is written. A part's extent joins `split`'s with
    /// its last.
    fn fill(&mut self, run: u64, side: usize, split: &mut Split) -> WcolResult<()> {
        self.sent = 0;
        self.block.resize(BLOCK_BYTES, 0);
        let mut len = 0;
        while self.part < PARTS {
            if self.stream.has_pending_output() {
                match self.stream.poll_write(&mut self.block[len..])? {
                    0 => break,
                    n => len += n,
                }
            } else if self.stream.ended() {
                let end = self.end + len as u64;
                let at = mem::replace(&mut self.start, end);
                split[self.part].extents[side].push(Extent { run, at, end });
                self.stream = RowBatchWcsEgress::new();
                self.part += 1;
            } else {
                self.queue()?;
            }
        }
        self.block.truncate(len);
        self.end += len as u64;
        Ok(())
    }

    /// Queue more of the part's rows, or its stream's end after the last. A part of no rows has
    /// no stream.
    fn queue(&mut self) -> WcolResult<()> {
        let first = self.part.checked_sub(1).map_or(0, |last| self.ends[last]);
        if first == self.ends[self.part] {
            self.part += 1;
            return Ok(());
        }
        match self.rows.next_batch_to(self.ends[self.part], STEP_BYTES)? {
            Some(rows) => self.stream.push_batch(rows),
            None => self.stream.push_end(),
        }
    }
}

impl Reading {
    fn new(mut part: Part, first: First) -> Self {
        let (splits, first) = (part.splits(first), part.first(first));
        part.extents.iter_mut().for_each(|side| side.reverse());
        Self {
            part,
            first,
            splits,
            stream: RowBatchWcsIngress::new(),
            block: Vec::new(),
            decoded: 0,
        }
    }

    /// Take the part's next rows of `side`, or wait while `host` reads them; `None` once it has no
    /// more.
    fn next_step(&mut self, side: usize, host: &mut Spill) -> WcolResult<Option<Step>> {
        if self.decoded < self.block.len() {
            let end = self.block.len().min(self.decoded + STEP_BYTES);
            self.stream.feed(&self.block[self.decoded..end])?;
            self.decoded = end;
            return Ok(Some(Step::Take(self.stream.take_batches())));
        }
        while let Some(extent) = self.part.extents[side].last_mut() {
            if extent.at < extent.end {
                let len = (extent.end - extent.at).min(BLOCK_BYTES as u64) as usize;
                // Its bytes are not there to decode until the read is done.
                self.block.resize(len, 0);
                self.decoded = len;
                host.read(extent.run, extent.at, len, extent.end)?;
                extent.at += len as u64;
                return Ok(Some(Step::Wait));
            }
            mem::take(&mut self.stream).finish_feed()?;
            self.part.extents[side].pop();
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
