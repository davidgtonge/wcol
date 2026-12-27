//! A CSV file as the scan task's source. Its planner cuts the file into splits (`wcol-plan`'s
//! `csv`), which scans claim as they claim row groups. A split is read a window at a time, its
//! rows are found and parsed a batch at a time, and text is lent from the bytes read.
//!
//! The planner finds a split's start from the bytes around it, which cannot tell the inside of
//! a quoted field from the outside for sure. The scan can: the first split starts at a row's
//! start, so if each split's rows end where it ends, every split starts at one. A split whose
//! last row does not fails the scan. That holds for the splits before a row only once they are
//! read, so a scan that may end early is planned alone, to read them in order (`lower_splits`).

pub mod lines;
pub mod values;

use std::collections::VecDeque;
use std::mem;

use memchr::memchr;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{WcolBatch, WcolColumn};

use super::claims::{more, Claims, More};
use super::program::csv::{batch_bytes, CsvInput, Dialect, Split, ROW_BYTES, WINDOW_BYTES};
use super::program::ScanProgram;
use super::source::{Lent, Next};
use lines::{find_rows, Malformed, Spans, QUOTE};
use values::{Kind, Mistyped, Values};

/// The windows a scan holds: the one it parses, and the next.
const WINDOWS: usize = 2;

/// A window's buffer, with room after its bytes for the rest of the row it ends in.
const BUFFER_BYTES: usize = WINDOW_BYTES + ROW_BYTES;

/// The first of a scan's read tickets, apart from claim tickets, and how many there are: more
/// than its windows, so no two in flight share one.
const READ_TICKETS: u32 = 0x6000_0000;
const TICKETS: u32 = 1 << 16;

/// The bytes first copied from the next window to finish a row.
const FINISH_BYTES: usize = 4 << 10;

const PAST_SPLIT: &str = "a row runs past the end of its split, or a quote does not close";

/// What an error adds where the file has several splits.
const ONE_SPLIT: &str = ". A split may start inside quoted text whose lines look like rows: \
                         --nodes 1 reads the file as one split";

/// The most bytes of a field an error shows.
const SHOWN_BYTES: usize = 64;

pub struct CsvScan {
    source: u16,
    dialect: Dialect,
    splits: Vec<Split>,
    columns: Vec<Column>,
    claims: Option<Claims>,
    /// Splits at hand and not yet read: the source's own, or those of units claimed.
    ready: VecDeque<usize>,
    /// The split being read, and where its next window starts.
    reading: Option<(usize, u64)>,
    /// Windows read or being read, in the order of their rows: the first is parsed.
    windows: VecDeque<Window>,
    free: Vec<Box<[u8]>>,
    next_ticket: u32,
    batch: BatchRoom,
}

/// A column the scan lends: its id, which is its field's place in a row, and its values' kind.
struct Column {
    id: u32,
    name: String,
    kind: Kind,
}

/// A read of part of a split.
struct Window {
    source: u16,
    ticket: u32,
    split: usize,
    /// Where in the file it starts.
    start: u64,
    /// Whether its split ends with it.
    last: bool,
    /// Whether its split is the only one.
    alone: bool,
    /// Its bytes: those to read, then what is added to end its last row.
    len: usize,
    bytes: Bytes,
}

/// Where a window's bytes are.
enum Bytes {
    /// Being read into the buffer lent to the host.
    Lent,
    /// Being read: the host has given the first `filled`.
    Filling { buf: Box<[u8]>, filled: usize },
    /// All read.
    Landed(Landed),
}

struct Landed {
    buf: Box<[u8]>,
    parsed: usize,
    /// No whole row is left past `parsed`.
    spent: bool,
}

/// The batch lent last, in room kept for the next.
struct BatchRoom {
    /// The most rows a batch has, and those of the last.
    most: usize,
    rows: usize,
    /// Where in the first window its spans count from.
    base: usize,
    spans: Spans,
    values: Vec<Values>,
    present: Vec<Vec<u8>>,
}

impl CsvScan {
    pub fn open(program: &ScanProgram, input: &CsvInput) -> WcolResult<Self> {
        let refused = |why: &str| WcolError::new(ErrorClass::Refused, format!("CSV: {why}"));
        if program.row_id().is_some() {
            return Err(refused("its rows have no row ids"));
        }
        let column = |&id: &u32| {
            let entry: &CatalogColumn =
                (program.catalog.get(id as usize)).ok_or("CSV: no such column")?;
            Ok(Column {
                id,
                name: entry.name.clone(),
                kind: Kind::of(entry).ok_or_else(|| refused("a column of no CSV type"))?,
            })
        };
        let columns: Vec<Column> = (input.columns.iter())
            .map(column)
            .collect::<WcolResult<_>>()?;
        let all: Vec<u32> = (0..input.splits.len() as u32).collect();
        let (ready, claims) = match program.source.claim_units.as_slice() {
            [] => ((0..all.len()).collect(), None),
            units => (VecDeque::new(), Some(Claims::new(units, &all)?)),
        };
        let most = program.batch_rows as usize;
        Ok(Self {
            source: input.source,
            dialect: input.dialect,
            splits: input.splits.clone(),
            claims,
            ready,
            reading: None,
            windows: VecDeque::with_capacity(WINDOWS),
            free: (0..WINDOWS)
                .map(|_| vec![0; BUFFER_BYTES].into_boxed_slice())
                .collect(),
            next_ticket: 0,
            batch: BatchRoom {
                most,
                rows: 0,
                base: 0,
                spans: Spans::new(columns.len(), most),
                values: (columns.iter())
                    .map(|column| Values::new(column.kind, most))
                    .collect(),
                present: vec![vec![0; most]; columns.len()],
            },
            columns,
        })
    }

    /// What a scan of `input` in batches of `batch_rows` rows holds: its windows, a batch, and
    /// its splits and claims.
    pub fn bytes_for(input: &CsvInput, batch_rows: usize) -> usize {
        /// A split, its place among those at hand, and its entry in the claims' map.
        const SPLIT_BYTES: usize = 128;
        WINDOWS * BUFFER_BYTES
            + batch_bytes(input.columns.len(), batch_rows)
            + input.splits.len() * SPLIT_BYTES
    }

    /// Read ahead while a buffer is free, else parse the next batch.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        self.batch.rows = 0;
        self.leave_spent()?;
        if let Some(next) = self.read_ahead() {
            return Ok(next);
        }
        match self.windows.front().map(|front| &front.bytes) {
            None if matches!(more(self.claims.as_ref()), More::Claiming(_)) => {
                return Ok(Next::Claiming)
            }
            None => return Ok(Next::Done),
            Some(Bytes::Landed(Landed { spent: false, .. })) => {}
            // Spent, it waits for the next, which its last row goes on in.
            Some(_) => return Ok(Next::Reading),
        }
        self.parse()?;
        Ok(match self.lent(views)? {
            Some((batch, _)) => Next::Rows(batch, None),
            None => Next::Stepped,
        })
    }

    /// The rows last lent, again, until the next call to [`Self::next`].
    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        let batch = &self.batch;
        let (Some(window), rows @ 1..) = (self.windows.front(), batch.rows) else {
            return Ok(None);
        };
        let buffer = &window.landed()?.buf;
        views.reserve_exact(self.columns.len());
        for (k, column) in self.columns.iter().enumerate() {
            let (column, nulls) = (column.id, &batch.present[k][..rows]);
            views.push(match &batch.values[k] {
                Values::Ints(ints) => WcolColumn::I64 {
                    column,
                    values: ints.view().slice(0..rows),
                    nulls,
                },
                Values::Floats(floats) => WcolColumn::F64 {
                    column,
                    values: floats.view().slice(0..rows),
                    nulls,
                },
                Values::Text => WcolColumn::Utf8 {
                    column,
                    offsets: &batch.spans.starts[k][..rows],
                    lengths: Some(&batch.spans.lengths[k][..rows]),
                    bytes: &buffer[batch.base..],
                    nulls,
                },
            });
        }
        let batch = WcolBatch {
            row_count: rows,
            dict_scope: window.split as u32,
            columns: views,
        };
        Ok(Some((batch, None)))
    }

    /// Read the next window into a free buffer, or claim a split to read.
    fn read_ahead(&mut self) -> Option<Next<'static>> {
        if self.free.is_empty() {
            return None;
        }
        let next = self.reading.take().or_else(|| {
            let split = self.ready.pop_front()?;
            Some((split, self.splits[split].start))
        });
        let Some((split, start)) = next else {
            let claims = self.claims.as_mut()?;
            return (claims.more == More::Claimable).then(|| claims.ask());
        };
        let end = self.splits[split].end;
        let len = (end - start).min(WINDOW_BYTES as u64);
        let last = start + len == end;
        self.reading = (!last).then_some((split, start + len));
        let ticket = READ_TICKETS + self.next_ticket;
        self.next_ticket = (self.next_ticket + 1) % TICKETS;
        self.windows.push_back(Window {
            source: self.source,
            ticket,
            split,
            start,
            last,
            alone: self.splits.len() == 1,
            len: len as usize,
            bytes: Bytes::Filling {
                buf: self.free.pop()?,
                filled: 0,
            },
        });
        Some(Next::Read {
            ticket,
            source: self.source,
            offset: start,
            length: len as u32,
        })
    }

    /// Free the first window's buffer once it is spent, or finish the row it ends in with the
    /// start of the next, once that has landed.
    fn leave_spent(&mut self) -> WcolResult<()> {
        let Some(front) = self.windows.front_mut() else {
            return Ok(());
        };
        let Bytes::Landed(landed @ Landed { spent: true, .. }) = &mut front.bytes else {
            return Ok(());
        };
        if landed.parsed == front.len {
            self.free.push(mem::take(&mut landed.buf));
            self.windows.pop_front();
            return Ok(());
        }
        if front.last {
            return Err(front.bad(0, PAST_SPLIT));
        }
        let mut both = self.windows.iter_mut();
        if let (Some(front), Some(next)) = (both.next(), both.next()) {
            if next.has_landed() {
                front.finish_row(next, &self.dialect)?;
            }
        }
        Ok(())
    }

    /// Find and read the next batch of the first window.
    fn parse(&mut self) -> WcolResult<()> {
        let Self {
            dialect,
            columns,
            windows,
            batch,
            ..
        } = self;
        let window = windows.front_mut().ok_or("CSV: no window to parse")?;
        let wanted: Vec<u32> = columns.iter().map(|column| column.id).collect();
        let found = find_rows(
            window.unparsed()?,
            dialect,
            &wanted,
            &mut batch.spans,
            batch.most,
        )
        .map_err(|why| window.malformed(why, dialect))?;
        for (k, column) in columns.iter().enumerate() {
            let starts = &mut batch.spans.starts[k][..found.rows];
            let lengths = &mut batch.spans.lengths[k][..found.rows];
            bare(window.unparsed_mut()?, dialect, column.id, starts, lengths)
                .map_err(|why| window.malformed(why, dialect))?;
            for (present, &length) in batch.present[k].iter_mut().zip(&*lengths) {
                *present = u8::from(length != 0);
            }
            batch.values[k]
                .fill(column.kind, window.unparsed()?, starts, lengths)
                .map_err(|Mistyped(row)| {
                    window.mistyped(column, starts[row] as usize, lengths[row] as usize)
                })?;
        }
        let landed = window.landed_mut()?;
        batch.base = landed.parsed;
        batch.rows = found.rows;
        landed.parsed += found.bytes;
        landed.spent = found.rows < batch.most;
        Ok(())
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        let claims = (self.claims.as_mut()).ok_or("a claim answer without claims")?;
        self.ready.extend(claims.answer(ticket, bytes)?);
        Ok(())
    }

    pub fn room(&mut self, ticket: u32) -> WcolResult<&mut [u8]> {
        let window = self.window(ticket)?;
        let Bytes::Filling { buf, filled } = &mut window.bytes else {
            return Err("CSV: a lent buffer".into());
        };
        Ok(&mut buf[*filled..window.len])
    }

    /// Lend a whole read's buffer: what the host reads goes to its start.
    pub fn lend(&mut self, ticket: u32) -> WcolResult<Box<[u8]>> {
        let window = self.window(ticket)?;
        match &mut window.bytes {
            Bytes::Filling { buf, filled: 0 } => {
                let buf = mem::take(buf);
                window.bytes = Bytes::Lent;
                Ok(buf)
            }
            Bytes::Filling { filled, .. } => Err(format!(
                "read ticket {ticket} is {filled} bytes filled: only a whole read is lent"
            )
            .into()),
            Bytes::Lent | Bytes::Landed(_) => Err("CSV: a buffer lent already".into()),
        }
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        let window = self.window(ticket)?;
        if !matches!(window.bytes, Bytes::Lent) || buf.len() != BUFFER_BYTES {
            return Err(format!("read ticket {ticket} lent no buffer of that size").into());
        }
        window.bytes = Bytes::Filling { buf, filled: 0 };
        self.landed(ticket, len)
    }

    /// The host read the next `len` bytes of `ticket`. The file's last row may lack its newline.
    pub fn landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        let window = self.window(ticket)?;
        let Bytes::Filling { buf, filled } = &mut window.bytes else {
            return Err("CSV: a lent buffer".into());
        };
        if len > window.len - *filled {
            return Err(format!(
                "read ticket {ticket} gave {len} bytes past {filled} of a {}-byte read",
                window.len
            )
            .into());
        }
        *filled += len;
        if *filled == window.len {
            let mut buf = mem::take(buf);
            if window.last && buf[..window.len].last() != Some(&b'\n') {
                buf[window.len] = b'\n';
                window.len += 1;
            }
            window.bytes = Bytes::Landed(Landed {
                buf,
                parsed: 0,
                spent: false,
            });
        }
        Ok(())
    }

    fn window(&mut self, ticket: u32) -> WcolResult<&mut Window> {
        (self.windows.iter_mut())
            .find(|window| window.ticket == ticket && !window.has_landed())
            .ok_or_else(|| format!("unknown read ticket {ticket}").into())
    }
}

impl Window {
    fn has_landed(&self) -> bool {
        matches!(self.bytes, Bytes::Landed(_))
    }

    fn landed(&self) -> WcolResult<&Landed> {
        match &self.bytes {
            Bytes::Landed(landed) => Ok(landed),
            Bytes::Lent | Bytes::Filling { .. } => Err("CSV: a window not read yet".into()),
        }
    }

    fn landed_mut(&mut self) -> WcolResult<&mut Landed> {
        match &mut self.bytes {
            Bytes::Landed(landed) => Ok(landed),
            Bytes::Lent | Bytes::Filling { .. } => Err("CSV: a window not read yet".into()),
        }
    }

    fn unparsed(&self) -> WcolResult<&[u8]> {
        let landed = self.landed()?;
        Ok(&landed.buf[landed.parsed..self.len])
    }

    fn unparsed_mut(&mut self) -> WcolResult<&mut [u8]> {
        let len = self.len;
        let landed = self.landed_mut()?;
        Ok(&mut landed.buf[landed.parsed..len])
    }

    /// Take the rest of the row this window ends in from the start of `next`.
    fn finish_row(&mut self, next: &mut Window, dialect: &Dialect) -> WcolResult<()> {
        let (len, begun) = (self.len, self.unparsed()?.len());
        let most = next.len.min(ROW_BYTES);
        let mut copied = 0;
        while copied < most {
            let more = copied..(copied.max(FINISH_BYTES / 2) * 2).min(most);
            self.landed_mut()?.buf[len + more.start..len + more.end]
                .copy_from_slice(&next.landed()?.buf[more.clone()]);
            copied = more.end;
            self.len = len + copied;
            let row = find_rows(self.unparsed()?, dialect, &[], &mut Spans::new(0, 0), 1)
                .map_err(|why| self.malformed(why, dialect))?;
            if row.bytes > begun {
                self.len = len - begun + row.bytes;
                self.landed_mut()?.spent = false;
                next.landed_mut()?.parsed = row.bytes - begun;
                return Ok(());
            }
        }
        if next.last && most == next.len {
            return Err(self.bad(0, PAST_SPLIT));
        }
        let what = format!("a row of more than {ROW_BYTES} bytes, or a quote that does not close");
        Err(self.bad(0, what))
    }

    /// An error at byte `at` of the unparsed bytes.
    fn bad(&self, at: usize, what: impl std::fmt::Display) -> WcolError {
        let parsed = self.landed().map_or(0, |landed| landed.parsed);
        let place = self.start + (parsed + at) as u64;
        let help = if self.alone { "" } else { ONE_SPLIT };
        let message = format!("CSV: byte {place} of the file: {what}{help}");
        WcolError::new(ErrorClass::BadInput, message).of_source(self.source)
    }

    fn malformed(&self, why: Malformed, dialect: &Dialect) -> WcolError {
        let (at, what) = why.describe(self.unparsed().unwrap_or(&[]), dialect);
        self.bad(at, what)
    }

    fn mistyped(&self, column: &Column, start: usize, length: usize) -> WcolError {
        let bytes = self.unparsed().unwrap_or(&[]);
        let shown = length.min(SHOWN_BYTES);
        let field = String::from_utf8_lossy(&bytes[start..start + shown]);
        let (name, kind) = (&column.name, column.kind.name());
        let help = match column.kind {
            Kind::Text => "",
            _ => ": it can be typed VARCHAR",
        };
        let what = format!("column {name} is {kind}, but holds {field:?}{help}");
        self.bad(start, what)
    }
}

/// Take off `column`'s fields what is around their values: the carriage return of a CRLF, and
/// quotes.
pub fn bare(
    bytes: &mut [u8],
    dialect: &Dialect,
    column: u32,
    starts: &mut [u32],
    lengths: &mut [u32],
) -> Result<(), Malformed> {
    if column + 1 == dialect.columns {
        trim_returns(bytes, starts, lengths);
    }
    unquote(bytes, starts, lengths).map_err(|at| Malformed::Quote { at })
}

/// Take the carriage return of a CRLF off a row's last fields.
fn trim_returns(bytes: &[u8], starts: &[u32], lengths: &mut [u32]) {
    for (&start, length) in starts.iter().zip(lengths) {
        let field = &bytes[start as usize..][..*length as usize];
        *length -= u32::from(field.last() == Some(&b'\r'));
    }
}

/// Take the quotes off the fields that have them, and undouble those inside, in place: or where
/// a field does not end with its closing quote.
fn unquote(bytes: &mut [u8], starts: &mut [u32], lengths: &mut [u32]) -> Result<(), usize> {
    for (start, length) in starts.iter_mut().zip(lengths) {
        let at = *start as usize;
        let field = &mut bytes[at..at + *length as usize];
        if field.first() != Some(&QUOTE) {
            continue;
        }
        *length = match field {
            [_, inner @ .., QUOTE] => undouble(inner).map_err(|inside| at + 1 + inside)? as u32,
            _ => return Err(at),
        };
        *start += 1;
    }
    Ok(())
}

/// Write each doubled quote of `field` once: its length then, or where a quote is not doubled.
fn undouble(field: &mut [u8]) -> Result<usize, usize> {
    let Some(mut to) = memchr(QUOTE, field) else {
        return Ok(field.len());
    };
    let mut from = to;
    while from < field.len() {
        if field[from] == QUOTE {
            from += 1;
            if field.get(from) != Some(&QUOTE) {
                return Err(from - 1);
            }
        }
        field[to] = field[from];
        to += 1;
        from += 1;
    }
    Ok(to)
}

#[cfg(test)]
mod tests;
