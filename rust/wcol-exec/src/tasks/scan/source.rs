//! The scanner as the scan task's source (`docs/scan-task.md`).
//!
//! The scanner lends each batch until its next step, so the task routes each batch it lends
//! before stepping it again, taking it again with [`ParquetScan::lent`] if it needs more
//! than one task step. [`ParquetScan::next`] makes at most one scanner step, so that a lent
//! batch is returned out of no loop.

use std::collections::VecDeque;
use std::mem::size_of;
use std::ops::Range;

use wcol_parquet::column::{ColumnError, Problem};
use wcol_parquet::schedule::Op;
use wcol_parquet::{footer_budgets, reservation, Action, Budgets, Error, Event, Scanner};

use super::claims::{more, Claims, More};
use super::scan_memory::ScanMemory;

use crate::program::row_id::row_position;
use crate::program::types::CLAIM_TICKETS;
use crate::tasks::scan::program::absent::{self, ABSENT_SOURCE};
use crate::tasks::scan::program::scanner::{scan_config, source_offset, Dictionaries, RowGroupAt};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{WcolBatch, WcolColumn};
use wcol_predicate::Predicate;

use super::program::{RowGroups, ScanProgram};

use lending::{begin, lend, Lending, RowIds};
use room::ScannerRoom;
pub use skipping::skipping_bytes;
use skipping::Skipping;

/// The tickets of this scan's reads, apart from claim tickets.
const READ_TICKETS: Range<u32> = 0x6000_0000..0x8000_0000;

/// What the scan needs of the graph.
#[derive(Debug)]
pub enum Next<'s> {
    /// A host read: the file's bytes, or a claim from [`CLAIM_SOURCE`].
    Read {
        ticket: u32,
        source: u16,
        offset: u64,
        length: u32,
    },
    /// Rows lent until the next call, with a fused selection the scanner still owns.
    /// The slice is valid until the next [`ParquetScan::next`]: a lent batch pins it.
    Rows(WcolBatch<'s>, Option<&'s [u32]>),
    /// The scan moved on, with nothing for the host.
    Stepped,
    /// Nothing can be done until the host answers the growth the scanner's pages or dictionaries
    /// ask for ([`ParquetScan::growth`]).
    Grow,
    /// Reads are in flight, and nothing else can be done until one completes.
    Reading,
    /// A claim is in flight, and no read: no rows come until it is answered.
    Claiming,
    Done,
}

/// A scan of one [`ScanProgram`]'s chunks.
pub struct ParquetScan {
    scanner: Scanner,
    /// Each footer column's catalog name, for errors.
    names: Vec<String>,
    /// Row groups at hand and not yet given to the scanner, by footer index: the source's
    /// own, or those of units claimed.
    ready: VecDeque<usize>,
    claims: Option<Claims>,
    /// The room the scanner asked to fill, while unanswered.
    asked: Option<usize>,
    /// The row groups of the last answer, which its event borrows.
    given: Vec<usize>,
    /// Reads in flight with the bytes the host has given each, and those it finished, told to
    /// the scanner one a step.
    reads: Vec<(Op, usize)>,
    finished: VecDeque<Finished>,
    lending: Lending,
    skipping: Skipping,
    /// What the scan reserved at open; peaks come from its counters.
    reserved: ScanMemory,
    room: ScannerRoom,
}

#[derive(Clone, Copy, Debug)]
enum Finished {
    Done(Op),
    /// A read of absent columns' pages, which the scan fills itself, from this offset.
    Absent(Op, u64),
    Failed(Op),
}

/// The answer to the scanner's ask for up to `room` row groups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// Give this many of the row groups at hand.
    Give(usize),
    NoMore,
    Claim,
    /// Leave the ask open until the claim in flight is answered, or while a row group is
    /// queued for the first bound ([`Skipping::room`]).
    Hold,
}

/// Row groups at hand go first, so a claim is made only once those claimed are given: a scan
/// holds at most one unit it has not passed on, as ids, not memory. A unit larger than the
/// scanner's room is given across asks.
fn answer(room: usize, ready: usize, more: More) -> Answer {
    if ready > 0 {
        return Answer::Give(ready.min(room));
    }
    match more {
        More::Nothing => Answer::NoMore,
        More::Claimable => Answer::Claim,
        More::Claiming => Answer::Hold,
    }
}

/// Reads in flight number at most the scanner's window, and their ids only increase, so no
/// two in flight share a ticket.
fn read_ticket(op: Op) -> u32 {
    let span = u64::from(READ_TICKETS.end - READ_TICKETS.start);
    READ_TICKETS.start + (op.0 % span) as u32
}

/// A lent batch and its fused selection: the scanner's selection words, still pinned with the
/// batch, or `None` when the scan fuses no filter.
pub type Lent<'s> = (WcolBatch<'s>, Option<&'s [u32]>);

impl ParquetScan {
    /// Open a scan of `program`'s row groups with the settings its planner sized: its claim
    /// units if it has any, else its row groups in order.
    pub fn open(
        program: &ScanProgram,
        RowGroups { groups, scan }: &RowGroups,
        dictionaries: Dictionaries,
    ) -> WcolResult<Self> {
        let (source, catalog) = (&program.source, &program.catalog);
        let batch_rows = program.batch_rows as usize;
        let footer = program.footer().map_err(|err| err.to_string())?;
        let names: Vec<String> = footer
            .columns
            .iter()
            .map(|&id| catalog[id as usize].name.clone())
            .collect();
        let config = scan_config(scan, footer.columns.len(), batch_rows);
        let (ready, claims) = if source.claim_units.is_empty() {
            ((0..footer.row_groups.len()).collect(), None)
        } else {
            let claims = Claims::new(&source.claim_units, &of_one_object(&footer.row_groups)?)?;
            (VecDeque::new(), Some(claims))
        };
        let row_ids = footer.row_id.map(|column| RowIds {
            column,
            ids: vec![0; batch_rows],
            present: vec![1; batch_rows],
        });
        let reserved = ScanMemory {
            reserved: reservation(&footer.footer, &config)
                .map_err(|error| describe(error, &names, &footer.row_groups))?,
            dictionary_copy_reserved: dictionaries
                .copy_bytes(&footer.footer, config.dictionary_bytes),
            row_ids_reserved: row_ids.as_ref().map_or(0, |ids| {
                ids.ids.len() * size_of::<i64>() + ids.present.len()
            }),
            ..ScanMemory::default()
        };
        let skipping = Skipping::new(groups, &footer.columns, config.queued_row_groups);
        let all: Vec<usize> = (0..footer.columns.len()).collect();
        let bound = footer_budgets(&footer.footer, &all)
            .map_err(|error| describe(error, &names, &footer.row_groups))?;
        let copy =
            dictionaries.copy_bytes(&footer.footer, 1) - dictionaries.copy_bytes(&footer.footer, 0);
        let now = Budgets {
            page_bytes: config.page_bytes,
            dictionary_bytes: config.dictionary_bytes,
            string_bytes: config.string_bytes,
        };
        let room = ScannerRoom::new(now, bound, copy);
        let scanner = Scanner::new(footer.footer, config)
            .map_err(|error| describe(error, &names, &footer.row_groups))?;
        Ok(Self {
            scanner,
            names,
            ready,
            claims,
            asked: None,
            given: Vec::new(),
            reads: Vec::new(),
            finished: VecDeque::new(),
            lending: Lending {
                copies: match dictionaries {
                    Dictionaries::Lent => None,
                    Dictionaries::Copied => Some(vec![None; footer.columns.len()]),
                },
                dict_copied: 0,
                dict_held: 0,
                dict_held_peak: 0,
                columns: footer.columns,
                row_groups: footer.row_groups,
                row_group: None,
                rows_lent: 0,
                row_ids,
                roles: Vec::new(),
            },
            skipping,
            reserved,
            room,
        })
    }

    /// Compile fused filters. `specs` use planned column indexes (footer order).
    pub fn set_fusion(&mut self, fusion: wcol_parquet::Fusion) -> WcolResult<()> {
        let roles = fusion.roles.clone();
        let fused = !fusion.specs.is_empty() || fusion.rows != wcol_parquet::Listed::All;
        self.scanner
            .set_fusion(fusion)
            .map_err(|error| describe(error, &self.names, &self.lending.row_groups))?;
        if fused && self.scanner.selection().is_none() {
            return Err("fused predicates produced no selection".into());
        }
        self.lending.roles = roles;
        Ok(())
    }

    /// Drop the rows that fail `bound`, a predicate on a planned column, from the next row
    /// group on ([`Scanner::bound`]), and pass over unread each row group not yet given to the
    /// scanner whose column's footer bounds it leaves no row of.
    pub fn bound(&mut self, bound: Predicate) {
        self.skipping.bound = Some(bound.clone());
        self.skipping.awaiting = false;
        self.scanner.bound(bound);
    }

    /// Encoding-level kernel coverage for this scan so far.
    pub fn counters(&self) -> wcol_parquet::Counters {
        let mut counters = self.scanner.counters();
        counters.materialized_bytes += self.lending.dict_copied;
        counters
    }

    /// What this scan reserved, by part, and the most of the dictionary copy it has held.
    pub fn memory(&self) -> ScanMemory {
        ScanMemory {
            dictionary_copy_peak: self.lending.dict_held_peak,
            ..self.reserved
        }
    }

    /// Exclusive nanoseconds of page load versus value decode.
    pub fn source_ns(&self) -> wcol_parquet::SourceNs {
        self.scanner.source_ns()
    }

    /// The rows of each of the scan's row groups that `ids` names ([`rows_named`]).
    pub fn rows_named(&self, ids: Vec<i64>) -> Vec<Vec<u64>> {
        rows_named(ids, &self.lending.row_groups)
    }

    /// Make at most one scanner step: tell it a finished read or the answer to its ask, and
    /// say what it needs. `views` holds a lent batch's columns.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        if self.room.asked.is_some() {
            return Ok(Next::Grow);
        }
        let event = match self.finished.pop_front() {
            Some(Finished::Done(op)) => Event::Done(op),
            Some(Finished::Absent(op, offset)) => {
                let buffer = self.scanner.read_buffer(op);
                absent::read(
                    offset,
                    buffer.ok_or("the scanner has no buffer for its read")?,
                );
                Event::Done(op)
            }
            Some(Finished::Failed(op)) => Event::Failed(op),
            None => match self.answer_bounded() {
                Some(Answer::Give(count)) => {
                    self.asked = None;
                    self.given.clear();
                    self.given.extend(self.ready.drain(..count));
                    Event::RowGroups(&self.given)
                }
                Some(Answer::NoMore) => {
                    self.asked = None;
                    Event::NoMoreRowGroups
                }
                Some(Answer::Claim) => return self.claim(),
                Some(Answer::Hold) | None => Event::Poll,
            },
        };
        // Only fields apart from the scanner below: a lent batch borrows it until `'s`.
        match self.scanner.step(event) {
            Action::Read { op, offset, len } => {
                let (source, offset) = source_offset(offset);
                if source == ABSENT_SOURCE {
                    self.finished.push_back(Finished::Absent(op, offset));
                    return Ok(Next::Stepped);
                }
                self.reads.push((op, 0));
                let length =
                    u32::try_from(len).map_err(|_| format!("a {len}-byte read does not fit"))?;
                Ok(Next::Read {
                    ticket: read_ticket(op),
                    source,
                    offset,
                    length,
                })
            }
            Action::Batch(batch) => {
                begin(&batch, &mut self.lending)?;
                if !self.lending.roles.is_empty() && batch.selection().is_none() {
                    return Err("fused predicates produced no selection".into());
                }
                let selection = batch.selection();
                Ok(Next::Rows(lend(batch, &self.lending, views), selection))
            }
            Action::NeedRowGroups { room } => {
                self.asked = Some(room);
                Ok(Next::Stepped)
            }
            Action::Wait => {
                let more = more(self.claims.as_ref());
                let room = self.asked.map(|room| self.skipping.room(room));
                let idle = self.finished.is_empty() && self.reads.is_empty();
                if room == Some(0) && idle && more != More::Claiming {
                    // The scanner ended the row group it had queued with no bound from it, so
                    // the scan reads on as one without bounds.
                    self.skipping.awaiting = false;
                    return Ok(Next::Stepped);
                }
                let answerable = room.is_some_and(|room| {
                    room > 0 && answer(room, self.ready.len(), more) != Answer::Hold
                });
                if !self.finished.is_empty() || answerable {
                    Ok(Next::Stepped)
                } else if !self.reads.is_empty() {
                    Ok(Next::Reading)
                } else if more == More::Claiming {
                    Ok(Next::Claiming)
                } else {
                    Err("the scanner waits with no read or claim in flight".into())
                }
            }
            Action::Done => Ok(Next::Done),
            Action::Failed(error) => match self.room.ask(error) {
                true => Ok(Next::Grow),
                false => Err(describe(error, &self.names, &self.lending.row_groups)),
            },
        }
    }

    /// The growth the scanner's pages or dictionaries wait on the host for, encoded
    /// ([`crate::transport::spill`]).
    pub fn growth(&self) -> Option<&[u8]> {
        self.room.held.asking()
    }

    /// The host granted the growth [`Self::growth`] asks for, and the scanner's room grows by
    /// it, or refused it, which fails the scan as the page or dictionary did.
    pub fn grown(&mut self, ok: bool) -> WcolResult<()> {
        let (room, error) =
            (self.room.asked.take()).ok_or("a scan's growth answered with none asked for")?;
        let describe = |error| describe(error, &self.names, &self.lending.row_groups);
        self.room
            .held
            .answer(ok)
            .map_err(|refused| describe(error).context(refused))?;
        self.scanner.grow(room).map_err(describe)?;
        self.room.now = room;
        Ok(())
    }

    /// The rows [`Next::Rows`] last lent, again, until the next call to
    /// [`ParquetScan::next`]; `None` if that call lent none.
    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        let Some(batch) = self.scanner.lent() else {
            return Ok(None);
        };
        let selection = batch.selection();
        Ok(Some((lend(batch, &self.lending, views), selection)))
    }

    fn answer(&self) -> Option<Answer> {
        match self.skipping.room(self.asked?) {
            0 => Some(Answer::Hold),
            room => Some(answer(room, self.ready.len(), more(self.claims.as_ref()))),
        }
    }

    /// The answer to the scanner's ask, once the row groups at hand that the bound excludes
    /// are passed over.
    fn answer_bounded(&mut self) -> Option<Answer> {
        if self.asked.is_some() {
            let skipping = &self.skipping;
            self.ready.retain(|&g| !skipping.excludes(g));
        }
        self.answer()
    }

    fn claim(&mut self) -> WcolResult<Next<'static>> {
        let claims = self.claims.as_mut().ok_or("a claim without claims")?;
        Ok(claims.ask())
    }

    /// Where the host writes read `ticket`'s next bytes: the rest of the read's own buffer, so
    /// nothing is copied after the host's write (copy 1). [`Self::landed`] says how many it
    /// wrote. The buffer stays the read's until then, so the host may step in between.
    pub fn room(&mut self, ticket: u32) -> WcolResult<&mut [u8]> {
        let (op, filled) = self.reads[self.read_at(ticket)?];
        let buffer = self
            .scanner
            .read_buffer(op)
            .ok_or_else(|| format!("the scanner has no buffer for read ticket {ticket}"))?;
        Ok(&mut buffer[filled..])
    }

    /// Lend read `ticket`'s buffer to a host that reads its bytes into the buffer's start, on
    /// any thread, so nothing is copied after the read: [`Self::give_back`] returns it.
    pub fn lend(&mut self, ticket: u32) -> WcolResult<Box<[u8]>> {
        match self.reads[self.read_at(ticket)?] {
            (op, 0) => self
                .scanner
                .lend(op)
                .ok_or_else(|| format!("read ticket {ticket}'s buffer is lent already").into()),
            (_, filled) => Err(format!(
                "read ticket {ticket} is {filled} bytes filled: only a whole read is lent"
            )
            .into()),
        }
    }

    /// The host read `len` of `ticket`'s bytes into the start of `buf`, which [`Self::lend`]
    /// lent.
    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        let (op, _) = self.reads[self.read_at(ticket)?];
        self.scanner
            .give_back(op, buf)
            .map_err(|_| format!("read ticket {ticket} lent no buffer of that size"))?;
        self.landed(ticket, len)
    }

    /// The host wrote the next `len` of `ticket`'s bytes at the start of [`Self::room`]. The
    /// read is done once its buffer is full.
    pub fn landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        let at = self.read_at(ticket)?;
        let (op, filled) = self.reads[at];
        let size = self
            .scanner
            .read_buffer(op)
            .map_or(0, |buffer| buffer.len());
        if filled + len > size {
            return Err(format!(
                "read ticket {ticket} gave {len} bytes past {filled} of a {size}-byte read"
            )
            .into());
        }
        if filled + len == size {
            self.reads.swap_remove(at);
            self.finished.push_back(Finished::Done(op));
        } else {
            self.reads[at].1 += len;
        }
        Ok(())
    }

    /// The host gave up on `ticket`: a claim is asked again, and a read fails the scan.
    pub fn cancel_read(&mut self, ticket: u32) -> WcolResult<()> {
        if CLAIM_TICKETS.contains(&ticket) {
            let claims = self
                .claims
                .as_mut()
                .ok_or("a claim cancel without claims")?;
            return claims.cancel(ticket);
        }
        let at = self.read_at(ticket)?;
        let (op, _) = self.reads.swap_remove(at);
        self.finished.push_back(Finished::Failed(op));
        Ok(())
    }

    fn read_at(&self, ticket: u32) -> WcolResult<usize> {
        self.reads
            .iter()
            .position(|&(op, _)| read_ticket(op) == ticket)
            .ok_or_else(|| format!("unknown read ticket {ticket}").into())
    }

    /// The host's answer to claim `ticket`: a unit's id, or [`NO_UNIT`], in 4 bytes.
    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        let claims = self
            .claims
            .as_mut()
            .ok_or("a claim answer without claims")?;
        self.ready.extend(claims.answer(ticket, bytes)?);
        Ok(())
    }
}

/// The numbers of `row_groups` in the one object they are in, as claim units name them.
fn of_one_object(row_groups: &[RowGroupAt]) -> WcolResult<Vec<u32>> {
    if (row_groups.windows(2)).any(|two| two[0].source != two[1].source) {
        return Err("a scan of several objects claims units".into());
    }
    Ok(row_groups.iter().map(|at| at.row_group).collect())
}

/// The rows `ids` names in each of the scan's `row_groups`, ascending: what a filter on the row-id
/// column keeps, for the scanner to keep ([`wcol_parquet::Fusion::rows`]). Ids of other objects and
/// row groups name none of them.
fn rows_named(mut ids: Vec<i64>, row_groups: &[RowGroupAt]) -> Vec<Vec<u64>> {
    // An id packs a row under its row group: in id order, each group's rows come ascending.
    // Sorting the ids is the integer sort a filter's `IN` list already has, where sorting
    // each group's rows would be one more in the Wasm.
    ids.sort_unstable();
    ids.dedup();
    let mut rows = vec![Vec::new(); row_groups.len()];
    for position in ids.into_iter().filter_map(row_position) {
        let named = RowGroupAt {
            source: position.source,
            row_group: position.row_group,
        };
        if let Some(at) = row_groups.iter().position(|&at| at == named) {
            rows[at].push(position.row);
        }
    }
    rows
}

/// A column chunk's problem's class: one past what the scan's buffers hold is WCOL's limit on a
/// valid file; any other, the file is invalid.
fn problem_class(problem: Problem) -> ErrorClass {
    match problem {
        Problem::PageTooLarge(_)
        | Problem::DictionaryTooLarge { .. }
        | Problem::HeaderTooLarge
        | Problem::ValueTooLong => ErrorClass::Refused,
        Problem::Malformed(_)
        | Problem::UndeclaredIds
        | Problem::Rows
        | Problem::Bytes
        | Problem::DictionaryOrder => ErrorClass::BadInput,
    }
}

/// A scan error naming the column, by its catalog name, and the row group in the file; classed
/// at the crate boundary.
fn describe(error: Error, names: &[String], row_groups: &[RowGroupAt]) -> WcolError {
    let class = match error {
        Error::OutOfMemory | Error::Read(_) => ErrorClass::Retryable,
        Error::Column(ColumnError { problem, .. }) => problem_class(problem),
        Error::Unsupported { .. } => ErrorClass::Refused,
        Error::Config(_) | Error::RowGroups => ErrorClass::Bug,
    };
    let column = |k: usize| names.get(k).map_or("?", String::as_str);
    let row_group = |g: usize| row_groups.get(g).map_or(-1, |at| i64::from(at.row_group));
    let message = match error {
        Error::Column(ColumnError {
            column: k,
            row_group: g,
            problem,
        }) => format!(
            "scanner: column {} in row group {}: {problem:?}",
            column(k),
            row_group(g)
        ),
        Error::Unsupported {
            column: k,
            row_group: Some(g),
            why,
        } => format!(
            "the scanner cannot scan column {} in row group {}: {why:?}",
            column(k),
            row_group(g)
        ),
        Error::Unsupported {
            column: k,
            row_group: None,
            why,
        } => format!("the scanner cannot scan column {}: {why:?}", column(k)),
        other => format!("scanner: {other:?}"),
    };
    WcolError::new(class, message)
}

mod lending;
mod room;
mod skipping;
#[cfg(test)]
mod tests;
