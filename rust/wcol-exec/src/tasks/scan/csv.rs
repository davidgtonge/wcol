//! A CSV file as the scan task's source. Its planner cuts the file into splits that start and
//! end at a row's start, each a row group of its scan (`wcol-plan`'s `csv`), so claims, units
//! and what follows the scan are as for Parquet. A split is one read; its rows are found and
//! parsed a batch at a time, and text is lent from the bytes read.
//!
//! The planner finds a split's start from the bytes around it, which cannot tell the inside of
//! a quoted field from the outside for sure. The scan can: the first split starts at a row's
//! start, so if each split's rows end where it ends, every split starts at one. A split whose
//! last row does not fails the scan.

pub mod lines;
pub mod values;

use std::collections::VecDeque;

use memchr::memchr;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{WcolBatch, WcolColumn};

use super::program::ingest::IngestGroup;
use super::program::ScanProgram;
use super::source::{more, Claims, More, Next};
use crate::program::types::CLAIM_TICKETS;
use lines::{find_rows, Dialect, Malformed, Spans};
use values::{Kind, Mistyped, Values};

/// The most rows a batch has: a batch's fields are found, then read column by column, so more
/// would leave the cache in between.
const BATCH_ROWS: usize = 4096;

/// The most bytes of a field an error shows.
const SHOWN_BYTES: usize = 64;

/// The buffers a scan reads into: the split it parses and the next.
const BUFFERS: usize = 2;

/// The first of a scan's read tickets, apart from claim tickets: one a split.
const READ_TICKETS: u32 = 0x6000_0000;

pub struct CsvScan {
    dialect: Dialect,
    source: u16,
    splits: Vec<Split>,
    names: Vec<String>,
    /// The catalog columns it lends, ascending: a column's id is its field's place in a row.
    columns: Vec<u32>,
    kinds: Vec<Kind>,
    /// Splits at hand and not yet read: the source's own, or those of units claimed.
    ready: VecDeque<usize>,
    claims: Option<Claims>,
    buffers: Buffers,
    batch: BatchRoom,
}

struct Split {
    row_group: u32,
    start: u64,
    len: usize,
}

/// Where each of the scan's [`BUFFERS`] is.
struct Buffers {
    free: Vec<Box<[u8]>>,
    reading: Vec<Reading>,
    /// Splits read, the first being parsed.
    loaded: VecDeque<Loaded>,
}

struct Reading {
    split: usize,
    filled: usize,
    /// `None` while lent to the host.
    buffer: Option<Box<[u8]>>,
}

struct Loaded {
    split: usize,
    buffer: Box<[u8]>,
    /// Its bytes, and those of them parsed.
    len: usize,
    parsed: usize,
}

/// The batch lent last, in room kept for the next.
struct BatchRoom {
    rows: usize,
    /// Where in the parsed split its spans count from.
    base: usize,
    spans: Spans,
    values: Vec<Values>,
    present: Vec<Vec<u8>>,
}

impl CsvScan {
    pub fn open(program: &ScanProgram, dialect: Dialect) -> WcolResult<Self> {
        let columns = super::program::scanner::chunk_columns(&program.source.groups);
        let refused = |why: &str| WcolError::new(ErrorClass::Refused, format!("CSV: {why}"));
        if program.row_id().is_some() {
            return Err(refused("a scan of one has no row ids"));
        }
        let entry = |&id: &u32| (program.catalog.get(id as usize)).ok_or("CSV: no such column");
        let entries: Vec<&CatalogColumn> = columns.iter().map(entry).collect::<Result<_, _>>()?;
        let kinds: Vec<Kind> = (entries.iter())
            .map(|entry| Kind::of(entry).ok_or_else(|| refused("a column of no CSV type")))
            .collect::<Result<_, _>>()?;
        let splits: Vec<Split> = (program.source.groups.iter())
            .map(split)
            .collect::<Result<_, _>>()?;
        let row_groups: Vec<u32> = splits.iter().map(|split| split.row_group).collect();
        let (ready, claims) = match program.source.claim_units.as_slice() {
            [] => ((0..splits.len()).collect(), None),
            units => (VecDeque::new(), Some(Claims::new(units, &row_groups)?)),
        };
        let rows = batch_rows(program);
        let buffer = || vec![0; buffer_bytes(&program.source.groups)].into_boxed_slice();
        Ok(Self {
            dialect,
            source: program.source.source,
            splits,
            names: entries.iter().map(|entry| entry.name.clone()).collect(),
            ready,
            claims,
            buffers: Buffers {
                free: (0..BUFFERS).map(|_| buffer()).collect(),
                reading: Vec::new(),
                loaded: VecDeque::new(),
            },
            batch: BatchRoom {
                rows: 0,
                base: 0,
                spans: Spans::new(columns.len(), rows),
                values: kinds.iter().map(|&kind| Values::new(kind, rows)).collect(),
                present: vec![vec![0; rows]; columns.len()],
            },
            columns,
            kinds,
        })
    }

    /// What a scan of `program` holds: its buffers, and a batch's spans, values and presence.
    pub fn bytes_for(program: &ScanProgram, columns: usize) -> usize {
        let rows = batch_rows(program);
        BUFFERS * buffer_bytes(&program.source.groups)
            + Spans::bytes_for(columns, rows)
            + columns * rows * (size_of::<i64>() + 1)
    }

    pub fn planned_columns(&self) -> &[u32] {
        &self.columns
    }

    /// Read ahead while a buffer is free, else parse the next batch.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        self.batch.rows = 0;
        self.buffers.reuse();
        if let Some(buffer) = self.buffers.free.pop() {
            if let Some(split) = self.ready.pop_front() {
                self.buffers.reading.push(Reading {
                    split,
                    filled: 0,
                    buffer: Some(buffer),
                });
                return Ok(Next::Read {
                    ticket: READ_TICKETS + split as u32,
                    source: self.source,
                    offset: self.splits[split].start,
                    length: self.splits[split].len as u32,
                });
            }
            self.buffers.free.push(buffer);
            if let (More::Claimable, Some(claims)) = (more(self.claims.as_ref()), &mut self.claims)
            {
                return Ok(claims.ask());
            }
        }
        if self.buffers.loaded.is_empty() {
            return Ok(match more(self.claims.as_ref()) {
                _ if !self.buffers.reading.is_empty() => Next::Reading,
                More::Claiming => Next::Claiming,
                More::Nothing | More::Claimable => Next::Done,
            });
        }
        self.parse()?;
        Ok(match self.lent(views)? {
            Some(batch) => Next::Rows(batch, None),
            None => Next::Stepped,
        })
    }

    /// The rows last lent, again, until the next call to [`Self::next`].
    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<WcolBatch<'v>>> {
        let BatchRoom {
            rows,
            base,
            spans,
            values,
            present,
        } = &self.batch;
        let (Some(loaded), 1..) = (self.buffers.loaded.front(), *rows) else {
            return Ok(None);
        };
        let rows = *rows;
        views.reserve_exact(self.columns.len());
        for (k, &column) in self.columns.iter().enumerate() {
            let nulls = &present[k][..rows];
            views.push(match &values[k] {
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
                    offsets: &spans.starts[k][..rows],
                    lengths: Some(&spans.lengths[k][..rows]),
                    bytes: &loaded.buffer[*base..],
                    nulls,
                },
            });
        }
        Ok(Some(WcolBatch {
            row_count: rows,
            dict_scope: self.splits[loaded.split].row_group,
            columns: views,
        }))
    }

    /// Find and read the next batch of the split being parsed.
    fn parse(&mut self) -> WcolResult<()> {
        let Self {
            dialect,
            splits,
            names,
            columns,
            kinds,
            buffers,
            batch,
            ..
        } = self;
        let loaded = buffers.loaded.front_mut().ok_or("CSV: no split to parse")?;
        let base = loaded.parsed;
        let bytes = &mut loaded.buffer[base..loaded.len];
        let place = splits[loaded.split].start + base as u64;
        let bad = |at: usize, what: String| {
            let message = format!("CSV: byte {} of the file: {what}", place + at as u64);
            WcolError::new(ErrorClass::BadInput, message)
        };
        let most = batch.present.first().map_or(BATCH_ROWS, Vec::len);
        let found =
            find_rows(bytes, dialect, columns, &mut batch.spans, most).map_err(
                |why| match why {
                    Malformed::Fields { at, found } => bad(
                        at,
                        format!(
                            "a row of {found} fields, where rows have {}",
                            dialect.columns
                        ),
                    ),
                    Malformed::Quote { at } => bad(at, "a quote inside a field".into()),
                },
            )?;
        if found.bytes == 0 {
            let what = "a row runs past the end of its split: a quoted field holds what looks \
                        like rows, or a quote does not close";
            return Err(bad(0, what.into()));
        }
        for (k, (&column, &kind)) in columns.iter().zip(&*kinds).enumerate() {
            let starts = &mut batch.spans.starts[k][..found.rows];
            let lengths = &mut batch.spans.lengths[k][..found.rows];
            if column + 1 == dialect.columns {
                trim_returns(bytes, starts, lengths);
            }
            unquote(bytes, dialect.quote, starts, lengths)
                .map_err(|at| bad(at, "a quoted field goes on after its quote".into()))?;
            for (present, &length) in batch.present[k].iter_mut().zip(&*lengths) {
                *present = u8::from(length != 0);
            }
            batch.values[k]
                .fill(kind, bytes, starts, lengths)
                .map_err(|Mistyped(row)| {
                    let (start, length) = (starts[row] as usize, lengths[row] as usize);
                    let shown = length.min(SHOWN_BYTES);
                    let field = String::from_utf8_lossy(&bytes[start..start + shown]);
                    let name = &names[k];
                    bad(
                        start,
                        format!("column {name} is {kind:?}, but holds {field:?}"),
                    )
                })?;
        }
        batch.base = base;
        batch.rows = found.rows;
        loaded.parsed += found.bytes;
        Ok(())
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        let claims = (self.claims.as_mut()).ok_or("a claim answer without claims")?;
        self.ready.extend(claims.answer(ticket, bytes)?);
        Ok(())
    }

    pub fn room(&mut self, ticket: u32) -> Result<&mut [u8], String> {
        let reading = self.buffers.reading(ticket)?;
        let len = self.splits[reading.split].len;
        let buffer = reading.buffer.as_mut().ok_or("CSV: a lent buffer")?;
        Ok(&mut buffer[reading.filled..len])
    }

    pub fn lend(&mut self, ticket: u32) -> Result<Box<[u8]>, String> {
        let reading = self.buffers.reading(ticket)?;
        Ok((reading.buffer.take()).ok_or("CSV: a buffer lent already")?)
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> Result<(), String> {
        self.buffers.reading(ticket)?.buffer = Some(buf);
        self.landed(ticket, len)
    }

    /// The host read the next `len` bytes of `ticket`: the split is loaded once whole, a
    /// newline added to a file that ends without one.
    pub fn landed(&mut self, ticket: u32, len: usize) -> Result<(), String> {
        let reading = self.buffers.reading(ticket)?;
        reading.filled += len;
        let split = &self.splits[reading.split];
        if reading.filled < split.len {
            return Ok(());
        }
        let at =
            (self.buffers.reading.iter()).position(|r| READ_TICKETS + r.split as u32 == ticket);
        let reading = self
            .buffers
            .reading
            .swap_remove(at.ok_or("CSV: an unknown read")?);
        let mut buffer = reading.buffer.ok_or("CSV: a lent buffer")?;
        let ends_file = split.start + split.len as u64 == self.dialect.file_bytes;
        let open = ends_file && buffer[..split.len].last() != Some(&b'\n');
        if open {
            buffer[split.len] = b'\n';
        }
        self.buffers.loaded.push_back(Loaded {
            split: reading.split,
            buffer,
            len: split.len + usize::from(open),
            parsed: 0,
        });
        Ok(())
    }

    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), String> {
        match (&mut self.claims, CLAIM_TICKETS.contains(&ticket)) {
            (Some(claims), true) => claims.cancel(ticket),
            _ => Err("the host gave up on a read".into()),
        }
    }
}

impl Buffers {
    /// Free the buffer of the split parsed to its end.
    fn reuse(&mut self) {
        let parsed = |loaded: &mut Loaded| loaded.parsed == loaded.len;
        self.free
            .extend(self.loaded.pop_front_if(parsed).map(|loaded| loaded.buffer));
    }

    fn reading(&mut self, ticket: u32) -> Result<&mut Reading, String> {
        (self.reading.iter_mut())
            .find(|reading| READ_TICKETS + reading.split as u32 == ticket)
            .ok_or_else(|| format!("unknown read ticket {ticket}"))
    }
}

/// The bytes of the file row group `group` stands for: those of each of its chunks.
fn split(group: &IngestGroup) -> Result<Split, String> {
    let chunk = group.chunks.first().ok_or("CSV: a split of no column")?;
    Ok(Split {
        row_group: group.row_group,
        start: chunk.offset,
        len: chunk.length as usize,
    })
}

/// The longest split's bytes, and room for the newline the file's last row may lack.
fn buffer_bytes(groups: &[IngestGroup]) -> usize {
    let chunks = groups.iter().flat_map(|group| &group.chunks);
    chunks.map(|chunk| chunk.length as usize).max().unwrap_or(0) + 1
}

fn batch_rows(program: &ScanProgram) -> usize {
    (program.batch_rows as usize).min(BATCH_ROWS)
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
fn unquote(
    bytes: &mut [u8],
    quote: u8,
    starts: &mut [u32],
    lengths: &mut [u32],
) -> Result<(), usize> {
    for (start, length) in starts.iter_mut().zip(lengths) {
        let at = *start as usize;
        let field = &mut bytes[at..at + *length as usize];
        if field.first() != Some(&quote) {
            continue;
        }
        let [_, inner @ .., last] = field else {
            return Err(at);
        };
        if *last != quote {
            return Err(at);
        }
        *start += 1;
        *length = undouble(inner, quote).ok_or(at)? as u32;
    }
    Ok(())
}

/// Write each doubled quote of `field` once: its length then, or `None` if a quote is not
/// doubled.
fn undouble(field: &mut [u8], quote: u8) -> Option<usize> {
    let Some(mut to) = memchr(quote, field) else {
        return Some(field.len());
    };
    let mut from = to;
    while from < field.len() {
        if field[from] == quote {
            from += 1;
            if field.get(from) != Some(&quote) {
                return None;
            }
        }
        field[to] = field[from];
        to += 1;
        from += 1;
    }
    Some(to)
}
