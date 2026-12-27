//! Decoding pages allocates nothing. Every page of every fixture, Snappy, gzip, ZSTD and
//! uncompressed, V1 and V2, is taken from its header through decompression into the page arena
//! to its rows, with one [`Decompressor`] and buffers allocated beforehand, and a counting
//! allocator sees no allocation while that happens. The arena is small enough that its pages
//! move. The scanner holds exactly `bytes_for` when it is built, never more on the way, with its
//! read window asked for zeroed (so the OS gives pages it faults in only as reads fill them), and
//! allocates nothing as it steps: every fixture column, and synthetic files of several row groups
//! of many pages. The one exception is a bound ([`Scanner::bound`]), compiled in the step that
//! begins the next row group.

// Only the file loader is used here; the rest serves the oracle tests.
#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "oracle/planned.rs"]
mod planned;
#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::PathBuf;

use support::{file, Rng};
use wcol_data::{Entries, WcolColumn};
use wcol_parquet::arena::Arena;
use wcol_parquet::codec::{Codec, Decompressor};
use wcol_parquet::encoding::{Encoding, Physical};
use wcol_parquet::footer;
use wcol_parquet::footer::Footer;
use wcol_parquet::internals::page;
use wcol_parquet::internals::page::{ColumnType, DataPage, Kind, Out};
use wcol_parquet::schedule::Op;
use wcol_parquet::{bytes_for, Action, Config, Event, Fusion, Scanner};
use wcol_predicate::{CmpOp, Literal, Predicate};

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    /// Bytes allocated less bytes freed on this thread, the most that reached, and the bytes
    /// asked for zeroed.
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
    static ZEROED: Cell<usize> = const { Cell::new(0) };
}

fn counted(layout: Layout) {
    let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + layout.size() as isize);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`; the counters only observe it"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        counted(layout);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        counted(layout);
        let _ = ZEROED.try_with(|n| n.set(n.get() + layout.size()));
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = LIVE.try_with(|live| live.set(live.get() - layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

/// What `f` returns, the bytes it left allocated and the most it held at once, and the bytes it
/// asked for zeroed.
fn held<T>(f: impl FnOnce() -> T) -> (T, isize, isize, usize) {
    let (live, zeroed) = (LIVE.with(Cell::get), ZEROED.with(Cell::get));
    PEAK.with(|peak| peak.set(live));
    let value = f();
    let peak = PEAK.with(Cell::get) - live;
    (
        value,
        LIVE.with(Cell::get) - live,
        peak,
        ZEROED.with(Cell::get) - zeroed,
    )
}

/// Rows per read, and the bytes a read's byte arrays may take.
const ROWS: usize = 4096;
const BYTES: usize = 1 << 20;

/// One read's output buffers, for every type.
struct Buffers {
    present: Vec<u8>,
    bools: Vec<u8>,
    int32: Vec<i32>,
    int64: Vec<i64>,
    float: Vec<f32>,
    double: Vec<f64>,
    ids: Vec<u32>,
    ends: Vec<u32>,
    data: Vec<u8>,
    used: usize,
    previous: Vec<u8>,
}

impl Buffers {
    fn new() -> Self {
        Self {
            present: vec![0; ROWS],
            bools: vec![0; ROWS],
            int32: vec![0; ROWS],
            int64: vec![0; ROWS],
            float: vec![0.0; ROWS],
            double: vec![0.0; ROWS],
            ids: vec![0; ROWS],
            ends: vec![0; ROWS],
            data: vec![0; BYTES],
            used: 0,
            previous: vec![0; BYTES],
        }
    }

    /// `present` and the output for `physical` values, or for ids.
    fn out(&mut self, physical: Physical, ids: bool) -> (&mut [u8], Out<'_>) {
        self.used = 0;
        let out = match (ids, physical) {
            (true, _) => Out::Ids(&mut self.ids),
            (_, Physical::Boolean) => Out::Bools(&mut self.bools),
            (_, Physical::Int32) => Out::Int32(&mut self.int32),
            (_, Physical::Int64) => Out::Int64(&mut self.int64),
            (_, Physical::Float) => Out::Float(&mut self.float),
            (_, Physical::Double) => Out::Double(&mut self.double),
            (_, _) => Out::Bytes {
                ends: &mut self.ends,
                data: &mut self.data,
                used: &mut self.used,
                previous: &mut self.previous,
            },
        };
        (&mut self.present, out)
    }
}

/// The decompressed size of each of a chunk's pages.
fn page_sizes(column: ColumnType, bytes: &[u8]) -> Vec<usize> {
    let (mut sizes, mut at) = (Vec::new(), 0);
    while at < bytes.len() {
        let (header, len) = page::header(&bytes[at..], column).unwrap().unwrap();
        at += len + header.stored;
        sizes.push(header.size);
    }
    sizes
}

#[test]
fn decoding_pages_allocates_nothing() {
    let _watchdog = support::watchdog();
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut chunks: Vec<(ColumnType, Vec<u8>)> = Vec::new();
    for dir in [
        here.join("../../tests/fixtures"),
        here.join("tests/fixtures"),
    ] {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "parquet") {
                let file = planned::open(&path).unwrap();
                for chunk in &file.plan.chunks {
                    chunks.push((file.column_type(chunk), file.chunk_bytes(chunk).to_vec()));
                }
            }
        }
    }
    // Room for eight slots' largest pages: the fixtures' pages, placed in turn across the eight
    // slots, add up to several times more, so the arena compacts.
    const SLOTS: usize = 8;
    let sizes: Vec<usize> = chunks.iter().flat_map(|(c, b)| page_sizes(*c, b)).collect();
    let largest = sizes.iter().max().unwrap();
    let mut arena = Arena::new(SLOTS * largest, SLOTS).unwrap();
    let total: usize = sizes.iter().sum();
    assert!(
        total > 4 * SLOTS * largest,
        "{total} bytes of pages, largest {largest}"
    );
    let mut buffers = Buffers::new();
    let mut decompressor = Decompressor::new([Codec::Zstd]).unwrap();
    let (mut pages, mut gzip, mut zstd) = (0, 0, 0);
    let before = allocs();
    for (index, (column, bytes)) in chunks.iter().enumerate() {
        let slot = index % SLOTS;
        let mut dictionary = None;
        let mut at = 0;
        while at < bytes.len() {
            let (header, len) = page::header(&bytes[at..], *column).unwrap().unwrap();
            let body = &bytes[at + len..at + len + header.stored];
            at += len + header.stored;
            let page = arena.place(slot, header.size).unwrap();
            header.decompress(body, page, &mut decompressor).unwrap();
            let page = arena.page(slot).unwrap();
            match header.kind {
                Kind::Dictionary { entries } => {
                    let (_, out) = buffers.out(column.physical, false);
                    page::dictionary(page, column.physical, entries, out).unwrap();
                    dictionary = Some(entries);
                }
                Kind::Data(data) => {
                    let mut reader = DataPage::new(page, data, dictionary).unwrap();
                    while reader.rows_left() > 0 {
                        let ids = data.encoding == Encoding::Dictionary;
                        let (present, out) = buffers.out(column.physical, ids);
                        assert!(reader.read(page, present, out).unwrap() > 0);
                    }
                }
            }
            pages += 1;
            gzip += usize::from(column.codec == Codec::Gzip);
            zstd += usize::from(column.codec == Codec::Zstd);
        }
    }
    assert_eq!(allocs(), before, "decoding {} pages allocated", pages);
    let counts = format!("{pages} pages, {gzip} gzip, {zstd} ZSTD");
    assert!(pages > 200 && gzip > 50 && zstd > 50, "{counts}");
}

/// Sorted: a directory lists its files in an order its filesystem picks, and the seeded draws
/// must land on the same columns on every machine.
fn fixtures() -> Vec<PathBuf> {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut paths: Vec<PathBuf> = [
        here.join("../../tests/fixtures"),
        here.join("tests/fixtures"),
    ]
    .iter()
    .flat_map(|dir| std::fs::read_dir(dir).unwrap())
    .map(|entry| entry.unwrap().path())
    .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
    .collect();
    paths.sort();
    paths
}

/// What scans did, to show the tests reach every case.
#[derive(Debug, Default)]
struct Seen {
    batches: usize,
    /// Batches byte arrays cut short.
    short: usize,
    /// Batch columns of dictionary ids: byte arrays', and numbers'.
    ids: usize,
    number_ids: usize,
    drops: u64,
}

/// Build a scanner of `bytes`, the file `footer` describes, checking it holds exactly
/// `bytes_for`, never more, with its read window asked for zeroed; then drive it to the end,
/// giving it row groups `order` as it asks and completing reads in random order, checking that
/// nothing allocates.
fn scan(
    bytes: &[u8],
    footer: Footer,
    config: Config,
    order: &[usize],
    rng: &mut Rng,
    seen: &mut Seen,
) {
    let expected = bytes_for(&footer, &config).unwrap();
    let (window, columns, batch_rows) = (config.window, config.columns.len(), config.batch_rows);
    let rows_of = footer.row_groups.clone();
    let mut batched = vec![0u64; rows_of.len()];
    let window_bytes = window * config.read_bytes;
    let (scanner, kept, peak, zeroed) = held(|| Scanner::new(footer, config, Fusion::default()));
    let mut scanner = scanner.unwrap();
    assert_eq!(
        (kept, peak),
        (expected as isize, expected as isize),
        "held when built"
    );
    assert!(zeroed >= window_bytes, "{zeroed} bytes asked for zeroed");
    let mut in_flight: Vec<Op> = Vec::with_capacity(window);
    let (mut given, mut next) = (0, Event::Poll);
    let before = allocs();
    loop {
        let action = scanner.step(next);
        let wait = matches!(action, Action::Wait);
        next = Event::Poll;
        match action {
            Action::Read { op, offset, len } => {
                let buf = scanner.read_buffer(op).expect("a read just asked for");
                buf.copy_from_slice(&bytes[offset as usize..][..len]);
                in_flight.push(op);
            }
            Action::Batch(batch) => {
                seen.batches += 1;
                for k in 0..columns {
                    if let WcolColumn::DictId { dictionary, .. } = batch.column(k, k as u32) {
                        match dictionary.as_entries() {
                            Entries::Bytes(..) => seen.ids += 1,
                            _ => seen.number_ids += 1,
                        }
                    }
                }
                let g = batch.row_group;
                let asked = (rows_of[g] - batched[g]).min(batch_rows as u64) as usize;
                seen.short += usize::from(batch.rows < asked);
                batched[g] += batch.rows as u64;
            }
            Action::NeedRowGroups { room } => {
                let n = (1 + rng.below(room as u64) as usize).min(order.len() - given);
                next = match n {
                    0 => Event::NoMoreRowGroups,
                    _ => Event::RowGroups(&order[given..given + n]),
                };
                given += n;
            }
            Action::Wait => {}
            Action::Done => break,
            other @ (Action::NeedRoom(_) | Action::Failed(_)) => panic!("{other:?}"),
        }
        let polling = matches!(next, Event::Poll);
        if polling && !in_flight.is_empty() && (wait || rng.one_in(2)) {
            let op = in_flight.swap_remove(rng.below(in_flight.len() as u64) as usize);
            next = Event::Done(op);
        }
        assert!(
            !(wait && matches!(next, Event::Poll)),
            "the scan waits on nothing"
        );
    }
    assert_eq!(allocs(), before, "allocated while scanning");
    seen.drops += scanner.drops();
}

/// Every column of every fixture, scanned alone.
#[test]
fn scanning_fixture_columns_allocates_only_when_built() {
    let _watchdog = support::watchdog();
    let (mut rng, mut seen) = (Rng(21), Seen::default());
    for path in fixtures() {
        let file = std::fs::read(&path).unwrap();
        let tail: &[u8; 8] = file[file.len() - 8..].try_into().unwrap();
        let range = footer::metadata_range(file.len() as u64, tail).unwrap();
        let metadata = &file[range.start as usize..range.end as usize];
        let footer = footer::read(metadata, range.start).unwrap();
        let order: Vec<usize> = (0..footer.row_groups.len()).collect();
        let largest = order
            .iter()
            .flat_map(|&g| (0..footer.leaves().len()).map(move |c| (g, c)))
            .map(|(g, c)| footer.chunk(g, c).largest_page() as usize)
            .max()
            .unwrap();
        for leaf in 0..footer.leaves().len() {
            let config = Config {
                columns: vec![leaf],
                batch_rows: 1 + rng.below(4000) as usize,
                page_bytes: 2 * largest,
                dictionary_bytes: 8 * largest,
                string_bytes: 1 << 20,
                window: 4,
                ahead: 2,
                read_bytes: 1 << 14,
                gap_bytes: 64,
                header_bytes: 128,
                queued_row_groups: 2,
            };
            scan(&file, footer.clone(), config, &order, &mut rng, &mut seen);
        }
    }
    assert!(seen.batches > 1000, "{seen:?}");
}

/// Synthetic files of several row groups of many pages, their columns scanned together: pages
/// move as the arena compacts, dictionaries fall back, batches are cut short and keep rows.
#[test]
fn scanning_synthetic_files_allocates_only_when_built() {
    let _watchdog = support::watchdog();
    let (mut rng, mut seen) = (Rng(22), Seen::default());
    for _ in 0..100 {
        let file = file::file(&mut rng);
        let columns: Vec<usize> = (0..file.footer.leaves().len()).collect();
        let window = 1 + rng.below(6) as usize;
        let config = Config {
            string_bytes: file.string_bytes(&columns, rng.below(2000) as usize),
            columns,
            batch_rows: 1 + rng.below(400) as usize,
            page_bytes: file.page_bytes(),
            dictionary_bytes: file.dictionary_bytes(),
            window,
            ahead: rng.below(window as u64) as usize,
            read_bytes: [7, 500, 4096][rng.below(3) as usize],
            gap_bytes: rng.below(64),
            header_bytes: 128,
            queued_row_groups: 1 + rng.below(3) as usize,
        };
        let order: Vec<usize> = (0..file.row_groups.len()).collect();
        scan(
            &file.bytes,
            file.footer,
            config,
            &order,
            &mut rng,
            &mut seen,
        );
    }
    let Seen {
        short,
        ids,
        number_ids,
        drops,
        ..
    } = seen;
    assert!(
        short > 300 && ids > 300 && number_ids > 300 && drops > 0,
        "{seen:?}"
    );
}

/// A top-k gives its scan a bound after every batch ([`Scanner::bound`]). The scan compiles
/// the last one given when it begins a row group, which allocates its predicates: a step that
/// begins none allocates nothing, and neither does a bound given again, which is not compiled
/// again.
#[test]
fn a_bound_allocates_only_where_a_row_group_begins() {
    let _watchdog = support::watchdog();
    let mut rng = Rng(23);
    let (mut compiled, mut scanned) = (0, 0);
    while scanned < 100 {
        let file = file::file(&mut rng);
        let is_int = |&(physical, _): &(Physical, bool)| {
            matches!(physical, Physical::Int32 | Physical::Int64)
        };
        let Some(slot) = file.layouts.iter().position(is_int) else {
            continue;
        };
        scanned += 1;
        let columns: Vec<usize> = (0..file.layouts.len()).collect();
        let config = Config {
            string_bytes: file.string_bytes(&columns, 0),
            columns,
            batch_rows: 1 + rng.below(400) as usize,
            page_bytes: file.page_bytes(),
            dictionary_bytes: file.dictionary_bytes(),
            window: 2,
            ahead: 1,
            read_bytes: 4096,
            gap_bytes: 0,
            header_bytes: 128,
            queued_row_groups: 1,
        };
        let rows_of = file.footer.row_groups.clone();
        let mut scanner = Scanner::new(file.footer, config, Fusion::default()).unwrap();
        // One bound all through, or another after every batch.
        let changes = rng.one_in(2);
        let bound = |value| Predicate::Compare {
            column: slot as u32,
            op: CmpOp::NotEq,
            value: Literal::Int(value),
        };
        let (mut batched, mut batches) = (vec![0u64; rows_of.len()], 0);
        // Whether the step to come may begin a row group: it is given one, or ends one.
        let (mut next, mut begins, mut given, mut allocating) = (Event::Poll, false, 0, 0);
        loop {
            let before = allocs();
            let action = scanner.step(next);
            let allocated = allocs() - before;
            assert!(
                allocated == 0 || begins,
                "a step that begins no row group allocated"
            );
            allocating += u64::from(allocated > 0);
            (next, begins) = (Event::Poll, false);
            match action {
                Action::Read { op, offset, len } => {
                    let buf = scanner.read_buffer(op).expect("a read just asked for");
                    buf.copy_from_slice(&file.bytes[offset as usize..][..len]);
                    next = Event::Done(op);
                }
                Action::Batch(batch) => {
                    let g = batch.row_group;
                    batched[g] += batch.rows as u64;
                    begins = batched[g] == rows_of[g];
                    batches += 1;
                    scanner.bound(bound(if changes { batches } else { 0 }));
                }
                Action::NeedRowGroups { .. } if given < rows_of.len() => {
                    next = Event::RowGroups(&ORDER[given..=given]);
                    (given, begins) = (given + 1, true);
                }
                Action::NeedRowGroups { .. } => next = Event::NoMoreRowGroups,
                Action::Wait => panic!("the scan waits on nothing"),
                Action::Done => break,
                other @ (Action::NeedRoom(_) | Action::Failed(_)) => panic!("{other:?}"),
            }
        }
        assert!(changes || allocating <= 1, "a bound given again compiled");
        compiled += allocating;
    }
    assert!(compiled > 50, "{compiled} steps compiled a bound");
}

/// Row groups in the file's order: a synthetic file has at most four.
const ORDER: [usize; 4] = [0, 1, 2, 3];
