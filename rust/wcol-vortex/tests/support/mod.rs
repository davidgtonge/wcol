//! A host that scans a file held in memory, and the digests of what it reads, as
//! `tests/fixtures/make.py` writes them for DuckDB's reading.

#![allow(dead_code, reason = "each test binary uses its part")]

use std::fmt::Write;

use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{FloatValues, IntValues, WcolColumn};
use wcol_vortex::{open, Action, Config, Event, Footer, Opening, Scanner};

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
pub fn footer(file: &[u8], first: usize) -> WcolResult<Footer> {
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
            WcolColumn::DictId { .. } => unreachable!("the scanner lends no dictionary ids"),
        };
        add(digest, if present == 0 { "\\N" } else { &value });
    }
}

/// How a scan is run.
pub struct Run {
    pub batch_rows: usize,
    pub memory_bytes: usize,
    /// Completes the reads in flight in an order of this seed's.
    pub seed: u64,
}

impl Default for Run {
    fn default() -> Self {
        Self {
            batch_rows: 8192,
            memory_bytes: 256 << 20,
            seed: 1,
        }
    }
}

/// Scans `columns` of `file` together, and digests each.
pub fn scan(file: &[u8], columns: &[usize], run: &Run) -> WcolResult<Vec<Digest>> {
    let footer = footer(file, 1 << 16)?;
    let mut digests: Vec<Digest> = columns
        .iter()
        .map(|&i| Digest {
            name: footer.columns[i].name.clone(),
            rows: 0,
            crc: crc32fast::Hasher::new(),
        })
        .collect();
    let mut scanner = Scanner::new(
        footer,
        Config {
            columns: columns.to_vec(),
            batch_rows: run.batch_rows,
            memory_bytes: run.memory_bytes,
        },
    )?;
    let mut rng = Rng(run.seed);
    // The reads asked for and not answered: their operation, place and length.
    let mut reads: Vec<(u64, usize, usize)> = Vec::new();
    let mut event = Event::Poll;
    // Far more steps than a scan of any fixture takes: a scan that does not end fails.
    for _ in 0..10_000_000 {
        match scanner.step(event)? {
            Action::Read { op, offset, len } => {
                reads.push((op, offset as usize, len));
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
                for (i, digest) in digests.iter_mut().enumerate() {
                    add_column(digest, &batch.column(i), batch.rows);
                }
                event = Event::Poll;
            }
            Action::Done => return Ok(digests),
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
