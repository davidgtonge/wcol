//! What the scanner examples share: a file and its footer, budgets sized as a planner would size
//! them, and a host that answers reads from memory. Nothing here uses the engine, so the Wasm
//! example can use it too.

use std::path::{Path, PathBuf};

use wcol_scanner_v2::encoding::Encoding;
use wcol_scanner_v2::footer::{self, Footer};
use wcol_scanner_v2::page::{self, Kind};
use wcol_scanner_v2::{footer_budgets, Action, Batch, Config, Error, Event};

/// Rows per batch, as the baseline reads them.
pub const BATCH_ROWS: usize = 32_768;
/// The scan's string buffer, which the byte-array columns whose pages may hold values share.
/// Dictionary-encoded byte arrays are given as ids and do not use it.
pub const STRING_BYTES: usize = 4 << 20;
/// Room for every test file's page headers, the largest 70 bytes.
pub const HEADER_BYTES: usize = 256;
/// The engine's fetch plan: reads of up to 2 MiB, bridging gaps of up to 128 KiB, 8 in flight.
pub const READ_BYTES: usize = 2 << 20;
pub const GAP_BYTES: u64 = 128 << 10;
pub const WINDOW: usize = 8;

/// The file the examples measure unless given another.
pub fn hits() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
}

/// The test files.
pub fn fixtures() -> Vec<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
        .collect();
    paths.sort();
    paths
}

/// A file's bytes and footer.
pub fn read(path: &Path) -> (Vec<u8>, Footer) {
    let bytes = std::fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let footer = footer::read(metadata, range.start).unwrap();
    (bytes, footer)
}

/// How to size the page and dictionary budgets.
#[derive(Clone, Copy, Debug)]
pub enum Sizing {
    /// From the footer alone, as a planner must: [`footer_budgets`].
    Footer,
    /// What the pages need, read from their headers: the least that works.
    Tight,
}

/// The page arena and dictionary budget a scan of `columns` needs: the most any row group
/// takes.
pub fn budgets(bytes: &[u8], footer: &Footer, columns: &[usize], sizing: Sizing) -> (usize, usize) {
    if let Sizing::Footer = sizing {
        let budgets = footer_budgets(footer, columns).unwrap();
        return (budgets.page_bytes, budgets.dictionary_bytes);
    }
    let mut most = (0, 0);
    for (g, &rows) in footer.row_groups.iter().enumerate() {
        if rows == 0 {
            continue;
        }
        let mut group = (0, 0);
        for &c in columns {
            let (page, dictionary) = pages(bytes, footer, g, c);
            group = (group.0 + page, group.1 + dictionary);
        }
        most = (most.0.max(group.0), most.1.max(group.1));
    }
    most
}

/// The most room chunk `(g, c)`'s pages take in the arena, and its dictionary's charge.
fn pages(bytes: &[u8], footer: &Footer, g: usize, c: usize) -> (usize, usize) {
    let chunk = footer.chunk(g, c);
    let column = footer.column_type(g, c).unwrap();
    let (mut at, end) = (chunk.start as usize, (chunk.start + chunk.len) as usize);
    let (mut largest, mut dictionary) = (0, 0);
    while at < end {
        let (header, len) = page::header(&bytes[at..end], column).unwrap().unwrap();
        let room = match header.kind {
            Kind::Dictionary { entries } => {
                dictionary += (entries as usize * 4).max(header.size);
                header.size
            }
            Kind::Data(data) if data.encoding == Encoding::DeltaByteArray => 2 * header.size,
            Kind::Data(_) => header.size,
        };
        largest = largest.max(room);
        at += len + header.stored;
    }
    (largest, dictionary)
}

/// Settings for a scan of `columns`, with [`STRING_BYTES`] if any of them may need it, queueing
/// as many row groups as reads can be in flight.
pub fn config(
    footer: &Footer,
    columns: &[usize],
    budgets: (usize, usize),
    window: usize,
) -> Config {
    let strings = footer_budgets(footer, columns).unwrap().strings;
    Config {
        columns: columns.to_vec(),
        batch_rows: BATCH_ROWS,
        page_bytes: budgets.0,
        dictionary_bytes: budgets.1,
        string_bytes: if strings { STRING_BYTES } else { 0 },
        window,
        ahead: window - 1,
        read_bytes: READ_BYTES,
        gap_bytes: GAP_BYTES,
        header_bytes: HEADER_BYTES,
        queued_row_groups: window,
    }
}

/// What a scan did.
#[derive(Clone, Copy, Debug, Default)]
pub struct Scanned {
    pub rows: u64,
    pub batches: usize,
    pub reads: usize,
    pub drops: u64,
}

/// Scan `bytes` with `scanner`, answering each read at once from memory and giving row groups in
/// order as they are asked for. Each batch goes to `to`.
pub fn scan(
    bytes: &[u8],
    scanner: &mut wcol_scanner_v2::Scanner,
    row_groups: usize,
    mut to: impl FnMut(&Batch),
) -> Result<Scanned, Error> {
    let mut scanned = Scanned::default();
    let (mut given, mut answer) = (0, [0usize; 64]);
    let mut event = Event::Poll;
    loop {
        // The answer to the last step, held until this one needs it.
        let next;
        let action = scanner.step(event);
        match action {
            Action::Read { op, offset, len } => {
                let buf = scanner.read_buffer(op).expect("a read just asked for");
                buf.copy_from_slice(&bytes[offset as usize..][..len]);
                scanned.reads += 1;
                next = Next::Done(op);
            }
            Action::Batch(batch) => {
                scanned.rows += batch.rows as u64;
                scanned.batches += 1;
                to(&batch);
                next = Next::Poll;
            }
            Action::NeedRowGroups { room } => {
                let n = room.min(answer.len()).min(row_groups - given);
                for (k, slot) in answer[..n].iter_mut().enumerate() {
                    *slot = given + k;
                }
                given += n;
                next = match n {
                    0 => Next::End,
                    _ => Next::Give(n),
                };
            }
            Action::Wait => panic!("the scan waits on nothing"),
            Action::Done => {
                scanned.drops = scanner.drops();
                return Ok(scanned);
            }
            Action::Failed(error) => return Err(error),
        }
        event = match next {
            Next::Poll => Event::Poll,
            Next::Done(op) => Event::Done(op),
            Next::Give(n) => Event::RowGroups(&answer[..n]),
            Next::End => Event::NoMoreRowGroups,
        };
    }
}

enum Next {
    Poll,
    Done(wcol_scanner_v2::schedule::Op),
    Give(usize),
    End,
}

pub fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}
