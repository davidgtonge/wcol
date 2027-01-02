//! A Vortex file as the scan task's source (`docs/vortex.md`). Its planner cuts the file into splits
//! of rows (`wcol-plan`'s `vortex`), which scans claim as they claim row groups, and one
//! `wcol-vortex` scanner reads the splits a scan has, one after another.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{WcolBatch, WcolColumn};
use wcol_parquet::{ColumnRole, Counters, Fusion};
use wcol_predicate::Predicate;
use wcol_vortex::{Action, Column, Config, Event, Filter, Scanner};

use super::claims::{Claims, More};
use super::program::scanner::Dictionaries;
use super::program::vortex::{VortexInput, BUDGETS, TEXT_BYTES};
use super::program::ScanProgram;
use super::source::{Lent, Next};
use crate::program::types::{ticket_after, READ_TICKETS};

pub struct VortexScan {
    source: u16,
    splits: Vec<Range<u64>>,
    /// The splits it reads.
    claims: Claims,
    scanner: Scanner,
    /// Reads in flight, and the scanner's numbers of those that have landed, told to it one a step.
    reads: Vec<Read>,
    landed: VecDeque<u64>,
    next_ticket: u32,
}

/// A segment being read.
struct Read {
    ticket: u32,
    /// The scanner's number of it.
    op: u64,
    len: usize,
    /// The bytes the host has given.
    filled: usize,
}

impl VortexScan {
    /// A scan of `input` whose scanner keeps the rows that pass `fusion`'s predicates, which are
    /// on its columns by their places.
    pub fn open(program: &ScanProgram, input: &VortexInput, fusion: Fusion) -> WcolResult<Self> {
        if program.row_id().is_some() {
            let why = "Vortex: its rows have no row ids";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let config = Config {
            batch_rows: program.batch_rows as usize,
            memory_bytes: usize::try_from(input.memory_bytes).unwrap_or(usize::MAX),
            text_bytes: TEXT_BYTES,
            // Rows that are kept would each time copy the whole of a dictionary lent.
            dictionary_bytes: match program.output.dictionaries() {
                Dictionaries::Lent => BUDGETS.dictionary_bytes,
                Dictionaries::Copied => 0,
            },
        };
        let filter = Filter {
            predicates: fusion.specs,
            tested_only: (fusion.roles.iter())
                .map(|&role| role == ColumnRole::FilterOnly)
                .collect(),
        };
        Ok(Self {
            source: input.source,
            splits: input.splits.clone(),
            claims: Claims::open(&program.source.claim_units, input.splits.len())?,
            scanner: Scanner::new(Arc::clone(&input.file), config, &filter)?,
            reads: Vec::new(),
            landed: VecDeque::new(),
            next_ticket: READ_TICKETS.start,
        })
    }

    /// What a scan of `input` in batches of `batch_rows` rows holds: its scanner's budget, what the
    /// scanner leaves out of that, and its splits and claims.
    pub fn bytes_for(input: &VortexInput, batch_rows: usize) -> usize {
        /// A split, its place among those at hand, and its entry in the claims' map.
        const SPLIT_BYTES: usize = 128;
        /// What a column takes that holds nothing yet, and its reads in flight.
        const COLUMN_BYTES: usize = 1 << 10;
        /// Eight bytes for each level of an array.
        const ROW_BYTES: usize = 64;
        let entries = |column: &Column| column.dictionaries.iter().map(|of| of.len).max();
        let entries = input.file.columns.iter().filter_map(entries).max();
        let rows = batch_rows.max(usize::try_from(entries.unwrap_or(0)).unwrap_or(usize::MAX));
        usize::try_from(input.memory_bytes)
            .unwrap_or(usize::MAX)
            .saturating_add(rows.saturating_mul(ROW_BYTES))
            // The filter's mask, and that of the batch before as it is made.
            .saturating_add(batch_rows.div_ceil(32) * 2 * size_of::<u32>())
            .saturating_add(input.file.columns.len() * COLUMN_BYTES)
            .saturating_add(input.splits.len() * SPLIT_BYTES)
    }

    /// Make at most one step of the scanner, or give it the next split.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        let event = self.landed.pop_front().map_or(Event::Poll, Event::Done);
        let source = self.source;
        let asked = match self.scanner.step(event) {
            Ok(Action::Read { op, offset, len }) => Some((op, offset, len)),
            Ok(Action::Wait) if self.landed.is_empty() => return Ok(Next::Reading),
            Ok(Action::Wait | Action::Passed) => return Ok(Next::Stepped),
            Ok(Action::Batch(_)) => None,
            Ok(Action::Done) => return self.next_split(),
            Err(why) => return Err(why.of_source(source)),
        };
        if let Some((op, offset, len)) = asked {
            let ticket = self.next_ticket;
            self.next_ticket = ticket_after(ticket, READ_TICKETS);
            let length = u32::try_from(len).map_err(|_| "Vortex: a segment past 32 bits")?;
            self.reads.push(Read {
                ticket,
                op,
                len,
                filled: 0,
            });
            return Ok(Next::Read {
                ticket,
                source,
                offset,
                length,
            });
        }
        Ok(match self.lent(views)? {
            Some((batch, selection)) => Next::Rows(batch, selection),
            None => Next::Stepped,
        })
    }

    fn next_split(&mut self) -> WcolResult<Next<'static>> {
        if let Some(split) = self.claims.ready.pop_front() {
            self.scanner.start(self.splits[split].clone())?;
            return Ok(Next::Stepped);
        }
        Ok(match self.claims.more {
            More::Nothing => Next::Done,
            More::Claimable => self.claims.ask(),
            More::Claiming(_) => Next::Claiming,
        })
    }

    /// The rows last lent, again, until the next call to [`Self::next`].
    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        let Some(batch) = self.scanner.batch() else {
            return Ok(None);
        };
        let columns = batch.columns();
        // No more than the floor counts, whichever are lent.
        views.reserve_exact(columns.size_hint().1.unwrap_or(0));
        views.extend(columns);
        let selection = batch.selection;
        let batch = WcolBatch::new(batch.rows, batch.scope, views)?;
        Ok(Some((batch, selection)))
    }

    /// Drop the rows that fail `bound` too, a predicate on a column by its place, from the next
    /// batch on.
    pub fn bound(&mut self, bound: Predicate) {
        self.scanner.bound(bound);
    }

    pub fn counters(&self) -> Counters {
        let counted = self.scanner.counters();
        Counters {
            rows_decoded: counted.rows_decoded,
            batches: counted.batches,
            batch_rows: counted.batch_rows,
            ..Counters::default()
        }
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        self.claims.answer(ticket, bytes)
    }

    pub fn room(&mut self, ticket: u32) -> WcolResult<&mut [u8]> {
        let (read, buffer) = self.reading(ticket)?;
        (buffer.get_mut(read.filled..)).ok_or_else(|| "Vortex: a lent buffer".into())
    }

    /// Lend a whole read's buffer: what the host reads goes to its start.
    pub fn lend(&mut self, ticket: u32) -> WcolResult<Box<[u8]>> {
        let (read, buffer) = self.reading(ticket)?;
        if read.filled != 0 || buffer.len() != read.len {
            let why = format!("read ticket {ticket} is begun or lent: only a whole read is lent");
            return Err(why.into());
        }
        Ok(mem::take(buffer).into_boxed_slice())
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        let (read, buffer) = self.reading(ticket)?;
        if buf.len() != read.len || buffer.len() == read.len && read.len > 0 {
            return Err(format!("read ticket {ticket} lent no buffer of that size").into());
        }
        *buffer = buf.into_vec();
        self.landed(ticket, len)
    }

    /// The host read the next `len` bytes of `ticket`.
    pub fn landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        let (read, buffer) = self.reading(ticket)?;
        if buffer.len() != read.len || len > read.len - read.filled {
            return Err(format!(
                "read ticket {ticket} gave {len} bytes past {} of a {}-byte read",
                read.filled, read.len
            )
            .into());
        }
        read.filled += len;
        if read.filled == read.len {
            let op = read.op;
            self.landed.push_back(op);
            self.reads.retain(|read| read.ticket != ticket);
        }
        Ok(())
    }

    /// The read `ticket`, in flight, and its buffer: empty while it is lent.
    fn reading(&mut self, ticket: u32) -> WcolResult<(&mut Read, &mut Vec<u8>)> {
        (self.reads.iter_mut())
            .find(|read| read.ticket == ticket)
            .and_then(|read| {
                let buffer = self.scanner.read_buffer(read.op)?;
                Some((read, buffer))
            })
            .ok_or_else(|| format!("unknown read ticket {ticket}").into())
    }
}
