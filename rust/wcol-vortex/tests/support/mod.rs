//! A host that scans a file held in memory, and the digests of what it reads, as
//! `tests/fixtures/make.py` writes them for DuckDB's reading.

#![allow(dead_code, reason = "each test binary uses its part")]

use std::fmt::Write;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{Entry, FloatValues, IntValues, WcolColumn};
use wcol_predicate::Predicate;
use wcol_vortex::{
    open, Action, Batch, Column, Config, Counters, Event, File, Filter, Opening, Scanner,
};

/// A deterministic random source.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The footer of `file`, read as a host would: its end first, then from where it is asked.
pub fn footer(file: &[u8], first: usize) -> WcolResult<File> {
    let mut from = file.len().saturating_sub(first);
    loop {
        match open(file.len() as u64, &file[from..])? {
            Opening::Footer(footer) => return Ok(footer),
            Opening::More { offset } => {
                assert!((offset as usize) < from, "asked for no more than it had");
                from = offset as usize;
            }
        }
    }
}

/// The columns of `file`, each of which is read.
pub fn columns(file: &[u8]) -> Vec<Column> {
    let listed = footer(file, 1 << 16).expect("a footer").columns;
    let read = listed.iter().map(|of| of.read().cloned());
    read.collect::<WcolResult<_>>().expect("columns read")
}

pub struct Digest {
    pub name: String,
    pub rows: u64,
    pub crc: crc32fast::Hasher,
}

fn add(digest: &mut Digest, value: &str) {
    digest.crc.update(value.as_bytes());
    digest.crc.update(b"\n");
    digest.rows += 1;
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

fn add_column(digest: &mut Digest, column: &WcolColumn<'_>, rows: usize) {
    for row in 0..rows {
        let (present, value) = match column {
            WcolColumn::I64 {
                values, present, ..
            } => (
                present[row],
                match values {
                    IntValues::I64(values) => values[row].to_string(),
                    IntValues::I32(values) => values[row].to_string(),
                    IntValues::Bools(values) => values[row].to_string(),
                },
            ),
            WcolColumn::F64 {
                values, present, ..
            } => (
                present[row],
                match values {
                    FloatValues::F64(values) => hex(&values[row].to_le_bytes()),
                    FloatValues::F32(values) => hex(&values[row].to_le_bytes()),
                },
            ),
            WcolColumn::Utf8 {
                offsets,
                bytes,
                present,
                ..
            } => (
                present[row],
                hex(&bytes[offsets[row] as usize..offsets[row + 1] as usize]),
            ),
            WcolColumn::DictId { present, .. } => (
                present[row],
                match column.entry(row).expect("an entry of each row's") {
                    Some(Entry::Bytes(value)) => hex(value),
                    Some(_) => unreachable!("only text has places in a dictionary"),
                    None => String::new(),
                },
            ),
        };
        add(digest, if present == 0 { "\\N" } else { &value });
    }
}

/// How a scan is run.
pub struct Run {
    pub batch_rows: usize,
    pub memory_bytes: usize,
    pub text_bytes: usize,
    pub dictionary_bytes: usize,
    /// The rows read, one range after another: all of the file's, if none is given.
    pub rows: Vec<Range<u64>>,
    /// Completes the reads in flight in an order of this seed's.
    pub seed: u64,
    pub filter: Filter,
}

impl Default for Run {
    fn default() -> Self {
        Self {
            batch_rows: 8192,
            memory_bytes: 256 << 20,
            text_bytes: 256 << 20,
            dictionary_bytes: 256 << 20,
            rows: Vec::new(),
            seed: 1,
            filter: Filter::default(),
        }
    }
}

/// Scans `columns` of `file` together, and digests each.
pub fn scan(file: &[u8], columns: &[usize], run: &Run) -> WcolResult<Vec<Digest>> {
    let names = footer(file, 1 << 16)?;
    let mut digests: Vec<Digest> = columns
        .iter()
        .map(|&i| Digest {
            name: names.columns[i].name().to_owned(),
            rows: 0,
            crc: crc32fast::Hasher::new(),
        })
        .collect();
    batches(file, columns, run, |batch| {
        for (i, digest) in digests.iter_mut().enumerate() {
            add_column(digest, &batch.column(i), batch.rows);
        }
    })?;
    Ok(digests)
}

/// The rows of a file's one text column, `None` for NULL.
pub fn text(file: &[u8]) -> WcolResult<Vec<Option<Vec<u8>>>> {
    let mut rows = Vec::new();
    batches(file, &[0], &Run::default(), |batch| {
        let column = batch.column(0);
        rows.extend((0..batch.rows).map(|row| match column.entry(row) {
            Ok(Some(Entry::Bytes(value))) => Some(value.to_vec()),
            Ok(None) => None,
            _ => panic!("no text"),
        }));
    })?;
    Ok(rows)
}

/// Gives `each` the batches of a scan of `columns` of `file`. Returns the reads it took.
pub fn batches(
    file: &[u8],
    columns: &[usize],
    run: &Run,
    mut each: impl FnMut(&Batch<'_>),
) -> WcolResult<usize> {
    filtered(file, columns, run, |_| None, |batch| each(batch)).map(|(reads, _)| reads)
}

/// The same, where `bound` may give the scanner a bound after each batch. Returns what the scan
/// counted too.
pub fn filtered(
    file: &[u8],
    columns: &[usize],
    run: &Run,
    mut bound: impl FnMut(&Batch<'_>) -> Option<Predicate>,
    mut each: impl FnMut(&Batch<'_>),
) -> WcolResult<(usize, Counters)> {
    let footer = footer(file, 1 << 16)?.only(columns)?;
    let whole = std::iter::once(0..footer.rows);
    let mut rows = whole
        .filter(|_| run.rows.is_empty())
        .chain(run.rows.clone());
    let mut scanner = Scanner::new(
        Arc::new(footer),
        Config {
            batch_rows: run.batch_rows,
            memory_bytes: run.memory_bytes,
            text_bytes: run.text_bytes,
            dictionary_bytes: run.dictionary_bytes,
        },
        &run.filter,
    )?;
    let mut rng = Rng(run.seed);
    // The reads asked for and not answered: their operation, place and length.
    let mut reads: Vec<(u64, usize, usize)> = Vec::new();
    let mut event = Event::Poll;
    let mut asked = 0;
    // Far more steps than a scan of any fixture takes: a scan that does not end fails.
    for _ in 0..10_000_000 {
        match scanner.step(event)? {
            Action::Read { op, offset, len } => {
                reads.push((op, offset as usize, len));
                asked += 1;
                event = Event::Poll;
            }
            Action::Wait => {
                assert!(!reads.is_empty(), "waits for no read");
                let (op, at, len) = reads.swap_remove(rng.below(reads.len() as u64) as usize);
                scanner
                    .read_buffer(op)
                    .ok_or_else(|| WcolError::from("no buffer for a read in flight"))?
                    .copy_from_slice(&file[at..at + len]);
                event = Event::Done(op);
            }
            Action::Batch(batch) => {
                assert!((1..=run.batch_rows).contains(&batch.rows));
                each(&batch);
                let bound = bound(&batch);
                bound.into_iter().for_each(|bound| scanner.bound(bound));
                event = Event::Poll;
            }
            Action::Passed => event = Event::Poll,
            Action::Done => match rows.next() {
                Some(rows) => {
                    scanner.start(rows)?;
                    event = Event::Poll;
                }
                None => return Ok((asked, scanner.counters())),
            },
        }
    }
    panic!("the scan does not end");
}

impl Digest {
    /// Its line of a `.digests` file.
    pub fn line(&self) -> String {
        let crc = self.crc.clone().finalize();
        format!("{}\t{}\t{crc:08x}", self.name, self.rows)
    }
}
