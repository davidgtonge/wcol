//! Rows a task keeps, past the memory its host grants: they go to the host in parts by a hash
//! of some key columns, and once the last has come each part is read back alone. Rows alike on
//! the keys are in one part, so a task whose work on a row needs only those does a part at a
//! time, in a sixteenth of the memory.
//!
//! - **A spill** gathers the rows held ([`GatheredRows`]), orders them by part, each part's as
//!   they came, and writes each part as a row stream of its own. It is one run, through one
//!   block, and a part's extents in the runs hold its rows in the order they came.
//! - **A part that does not fit** is split as it is read back, by the hash's next digit, as the
//!   task's input was by the first. One whose rows all have one hash does not split.
//! - **The runs are the host's**, as a reducer's are ([`Spill`]): one operation at a time, and
//!   nothing deleted before the task ends.
//!
//! The task holds rows and asks for room as if it had no spill, whose blocks are in its floor
//! ([`FLOOR_BYTES`]). Refused, it starts one
//! ([`RowSpill::start`]) and reads on once it is written ([`RowSpill::write`]). When its rows
//! have all come and any of them spilled, those it still holds spill too, and it takes each
//! part's ([`RowSpill::next_part`], [`RowSpill::load`]) as it took its input.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::wcs_frame::WCS_MAX_FRAME;
use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress};

use crate::kernels::sort::GatheredRows;
use crate::tasks::reduce::{Next, Spill};
use crate::transport::spill::RunParts;

/// The parts a spill makes: a digit of the hash each.
const PARTS: usize = 1 << DIGIT_BITS;
const DIGIT_BITS: u32 = 4;
/// The digits of the hash's low half. Its high half may have picked the task, so the rows of
/// one share it.
const LEVELS: u32 = u32::BITS / DIGIT_BITS;

/// Bytes in every write of a run but its last, and in the longest read.
const BLOCK_BYTES: usize = 256 << 10;
const _: () = assert!(BLOCK_BYTES >= WCS_MAX_FRAME, "a block holds any frame");
/// What its blocks take: one going out, one coming in, and the frame its end cut.
const BLOCKS: usize = 2 * BLOCK_BYTES + WCS_MAX_FRAME;
/// What a task that may spill has in its floor for it, so that refused any growth it still can:
/// its blocks, and where the parts of some hundred runs lie.
pub(crate) const FLOOR_BYTES: usize = BLOCKS + (64 << 10);
/// The bytes of rows encoded at a time, and of a block decoded at a time.
const STEP_BYTES: usize = 64 << 10;

/// The session of a rows task's runs, which no reducer has
/// ([`reducer_spill_session`](crate::transport::spill::reducer_spill_session)). A host that
/// keeps a job's runs together has one such task a job.
const SESSION: u64 = 0;

pub(crate) struct RowSpill {
    /// The columns whose hash picks a row's part.
    keys: Vec<u32>,
    host: Spill,
    /// Runs begun.
    runs: u64,
    writing: Option<Writing>,
    loading: Option<Loading>,
    /// The digit the rows coming now split by: the first for the task's input, and for a part
    /// read back, the one after that which made it.
    level: u32,
    /// The parts of the rows coming now, once some have spilled.
    split: Vec<Part>,
    /// The parts yet to be read back, each with the digit it splits by: the next last.
    parts: Vec<(u32, Part)>,
}

/// Rows alike on every digit so far: where they lie, in the order they came, and the least and
/// the greatest of their hashes.
struct Part {
    extents: Vec<Extent>,
    hashes: (u64, u64),
}

/// One row stream in a run.
struct Extent {
    run: u64,
    at: u64,
    end: u64,
}

/// A spill under way.
struct Writing {
    run: u64,
    /// The rows ordered by part, and where each part's end.
    rows: GatheredRows,
    ends: [usize; PARTS],
    /// The part being written: its stream, whether its end is queued, and where it starts in
    /// the run.
    part: usize,
    stream: RowBatchWcsEgress,
    ended: bool,
    start: u64,
    /// Whole frames, the run's bytes up to `end`; the host has taken the first `sent` of them.
    block: Vec<u8>,
    sent: usize,
    end: u64,
}

/// A part being read back.
struct Loading {
    hashes: (u64, u64),
    /// What is left to read, the next last.
    extents: Vec<Extent>,
    stream: RowBatchWcsIngress,
    /// Bytes read, of which `decoded` are.
    block: Vec<u8>,
    decoded: usize,
}

/// The part of a row whose keys hash to `hash`, split by digit `level`.
fn part_of(hash: u64, level: u32) -> usize {
    (hash >> (level * DIGIT_BITS)) as usize % PARTS
}

impl Part {
    fn new() -> Self {
        Self {
            extents: Vec::new(),
            hashes: (u64::MAX, 0),
        }
    }

    fn add(&mut self, hash: u64) {
        self.hashes = (self.hashes.0.min(hash), self.hashes.1.max(hash));
    }
}

impl RowSpill {
    /// Of rows whose parts `keys` pick, on a host whose runs take `parts`.
    pub(crate) fn new(keys: Vec<u32>, parts: RunParts) -> Self {
        Self {
            keys,
            host: Spill::new(SESSION, parts),
            runs: 0,
            writing: None,
            loading: None,
            level: 0,
            split: Vec::new(),
            parts: Vec::new(),
        }
    }

    /// What it may hold besides the rows its task counts: its blocks, and where its parts lie.
    pub(crate) fn held(&self) -> usize {
        let extents: usize = (self.parts.iter().map(|(_, part)| &part.extents))
            .chain(self.split.iter().map(|part| &part.extents))
            .chain(self.loading.iter().map(|part| &part.extents))
            .map(Vec::capacity)
            .sum();
        BLOCKS + extents * size_of::<Extent>()
    }

    /// Whether a spill would part the rows coming now: not those of one hash, nor past the
    /// last digit.
    pub(crate) fn splits(&self) -> bool {
        let one = |part: &Loading| part.hashes.0 == part.hashes.1;
        self.level < LEVELS && !self.loading.as_ref().is_some_and(one)
    }

    /// Whether any of the rows coming now have spilled.
    pub(crate) fn has_split(&self) -> bool {
        !self.split.is_empty()
    }

    /// Spill `held`, rows a scan sent, the last of those coming now to have come. Its task has
    /// room to gather and sort them.
    pub(crate) fn start(&mut self, held: Vec<OwnedWcolBatch>) -> Result<(), String> {
        let mut rows = GatheredRows::gather_scanned(held)?;
        let hashes = rows.hashes(&self.keys)?;
        if self.split.is_empty() {
            self.split.resize_with(PARTS, Part::new);
        }
        let mut counts = [0; PARTS];
        for &hash in &hashes {
            let part = part_of(hash, self.level);
            counts[part] += 1;
            self.split[part].add(hash);
        }
        // Where each part's next row goes, from its start on: its end, once all are placed.
        let mut ends = [0; PARTS];
        for part in 1..PARTS {
            ends[part] = ends[part - 1] + counts[part - 1];
        }
        let mut order = vec![0; hashes.len()];
        for (row, &hash) in hashes.iter().enumerate() {
            let at = &mut ends[part_of(hash, self.level)];
            order[*at] = row;
            *at += 1;
        }
        rows.keep(order);
        self.writing = Some(Writing {
            run: self.runs,
            rows,
            ends,
            part: 0,
            stream: RowBatchWcsEgress::new(),
            ended: false,
            start: 0,
            block: Vec::new(),
            sent: 0,
            end: 0,
        });
        self.runs += 1;
        Ok(())
    }

    /// Go on with a spill under way: whether there is one.
    pub(crate) fn write(&mut self) -> WcolResult<bool> {
        let Some(writing) = &mut self.writing else {
            return Ok(false);
        };
        if writing.sent == writing.block.len() {
            writing.fill(&mut self.split)?;
        }
        if writing.block.is_empty() {
            self.host.seal(writing.run)?;
        } else {
            let rest = &writing.block[writing.sent..];
            writing.sent += self.host.write(writing.run, rest)?;
        }
        Ok(true)
    }

    /// The rows coming now have all come, none of them held or all done with: read the next
    /// part back, if one is left. Its rows come next.
    pub(crate) fn next_part(&mut self) -> bool {
        let level = self.level + 1;
        let split = std::mem::take(&mut self.split).into_iter().rev();
        let filled = split.filter(|part| !part.extents.is_empty());
        self.parts.extend(filled.map(|part| (level, part)));
        let Some((level, mut part)) = self.parts.pop() else {
            return false;
        };
        part.extents.reverse();
        self.level = level;
        self.loading = Some(Loading {
            hashes: part.hashes,
            extents: part.extents,
            stream: RowBatchWcsIngress::new(),
            block: Vec::new(),
            decoded: 0,
        });
        true
    }

    /// The next rows of the part being read back, none while they are read; `None` once it has
    /// no more, or there is no such part.
    pub(crate) fn load(&mut self) -> WcolResult<Option<Vec<OwnedWcolBatch>>> {
        let Some(part) = &mut self.loading else {
            return Ok(None);
        };
        if part.decoded < part.block.len() {
            let end = part.block.len().min(part.decoded + STEP_BYTES);
            part.stream.feed(&part.block[part.decoded..end])?;
            part.decoded = end;
            return Ok(Some(part.stream.take_batches()));
        }
        let Some(extent) = part.extents.last_mut() else {
            self.loading = None;
            return Ok(None);
        };
        if extent.at == extent.end {
            std::mem::take(&mut part.stream).finish_feed()?;
            part.extents.pop();
            return Ok(Some(Vec::new()));
        }
        let len = (extent.end - extent.at).min(BLOCK_BYTES as u64) as usize;
        part.block.resize(len, 0);
        part.decoded = len;
        self.host.read(extent.run, extent.at, len, extent.end)?;
        extent.at += len as u64;
        Ok(Some(Vec::new()))
    }

    /// The runs' operations, for the host to serve.
    pub(crate) fn host(&self) -> &Spill {
        &self.host
    }

    /// The bytes the waiting put uploads.
    pub(crate) fn upload(&self) -> &[u8] {
        let written = (self.writing.as_ref()).map_or(&[][..], |w| &w.block[w.sent..]);
        self.host.part(written)
    }

    /// Where the waiting read's bytes go.
    pub(crate) fn read_into(&mut self) -> Option<&mut [u8]> {
        self.loading.as_mut().map(|part| &mut part.block[..])
    }

    /// The host has run the waiting operation.
    pub(crate) fn complete(&mut self, ok: bool) -> WcolResult<()> {
        match self.host.complete(ok)? {
            Next::Continue | Next::Host => {}
            Next::Done => match (&mut self.writing, &mut self.loading) {
                // Sealed: no byte was left to write.
                (Some(writing), _) if writing.block.is_empty() => self.writing = None,
                (Some(writing), _) => writing.sent = writing.block.len(),
                (None, Some(part)) => part.decoded = 0,
                (None, None) => return Err("a run operation no spill asked for".into()),
            },
            Next::Failed | Next::Refused => {
                return Err(WcolError::new(
                    ErrorClass::Retryable,
                    "the host failed an operation on a run of rows",
                ));
            }
        }
        Ok(())
    }
}

impl Writing {
    /// Put the next frames in the block, all the host has: as many whole ones as fit, and none
    /// once every row is written. A part's extent joins `split`'s with its last.
    fn fill(&mut self, split: &mut [Part]) -> WcolResult<()> {
        self.sent = 0;
        self.block.resize(BLOCK_BYTES, 0);
        let mut len = 0;
        while self.part < PARTS {
            if self.stream.has_pending_output() {
                match self.stream.poll_write(&mut self.block[len..])? {
                    0 => break,
                    n => len += n,
                }
            } else {
                self.queue(self.end + len as u64, split)?;
            }
        }
        self.block.truncate(len);
        self.end += len as u64;
        Ok(())
    }

    /// Queue what follows the frames written, up to `at` in the run: more of the part's rows,
    /// its stream's end, or, with its extent known, the next part.
    fn queue(&mut self, at: u64, split: &mut [Part]) -> WcolResult<()> {
        if let Some(rows) = self.rows.next_batch_to(self.ends[self.part], STEP_BYTES)? {
            return self.stream.push_batch(rows);
        }
        if at > self.start && !self.ended {
            self.ended = true;
            return self.stream.push_end();
        }
        if self.ended {
            split[self.part].extents.push(Extent {
                run: self.run,
                at: self.start,
                end: at,
            });
        }
        (self.stream, self.ended, self.start) = (RowBatchWcsEgress::new(), false, at);
        self.part += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
