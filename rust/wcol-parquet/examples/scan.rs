//! The scanner decoding every column of a file from memory in 32,768-row batches, best of 3. It
//! runs the whole [`Scanner`]: reads, scheduling, pages streaming into the arena, and the batch
//! rule, with a host that answers every read at once. Then every column in one scan.
//!
//! Memory: `bytes_for` less the read window, with budgets sized from the footer alone, as a
//! planner sizes them, and tight, from the page headers.
//!
//! ```text
//! cargo run --release --example scan --config 'profile.release.lto="fat"' \
//!     --config 'profile.release.codegen-units=1' [-- file.parquet]
//! ```

#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../tests/oracle/planned.rs"]
mod planned;
#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use wcol_data::catalog::PhysicalType;

use support::{mib, Sizing, READ_BYTES, WINDOW};
use wcol_parquet::{bytes_for, Config, Fusion, Scanner};

struct Tracking;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`; the counters only observe it"
)]
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(live, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Tracking = Tracking;

const RUNS: usize = 3;

/// The heap `f` held at its peak, above where it started.
fn peak_of<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let value = f();
    (value, PEAK.load(Relaxed) - base)
}

/// A scan's memory less its read window: what decoding holds.
fn decode_bytes(bytes: usize) -> usize {
    bytes - WINDOW * READ_BYTES
}

/// The best of [`RUNS`] scans with `config`, building the scanner untimed, and checking that it
/// holds exactly `bytes_for` throughout.
fn time_scan(
    bytes: &[u8],
    footer: &wcol_parquet::footer::Footer,
    config: &Config,
) -> (Duration, support::Scanned) {
    let expected = bytes_for(footer, config).unwrap();
    let mut best = (Duration::MAX, support::Scanned::default());
    for _ in 0..RUNS {
        // The scanner owns its footer and settings, which `bytes_for` does not count.
        let (owned, settings) = (footer.clone(), config.clone());
        let (mut scanner, built) =
            peak_of(|| Scanner::new(owned, settings, Fusion::default()).unwrap());
        assert_eq!(built, expected, "new allocates bytes_for");
        let ((time, scanned), held) = peak_of(|| {
            let start = Instant::now();
            let scanned = support::scan(bytes, &mut scanner, footer.row_groups().len(), |batch| {
                black_box(batch.rows);
            });
            (start.elapsed(), scanned.unwrap())
        });
        assert_eq!(held, 0, "a scan allocates nothing");
        assert_eq!(scanned.rows, footer.rows());
        if time < best.0 {
            best = (time, scanned);
        }
    }
    best
}

fn kind(physical: PhysicalType, dictionary: bool) -> String {
    let name = [
        "boolean",
        "int32",
        "int64",
        "int96",
        "float",
        "double",
        "byte_array",
        "fixed_len",
    ];
    let encoding = if dictionary { "dictionary" } else { "plain" };
    format!("{} {encoding}", name[physical.code() as usize])
}

#[derive(Default)]
struct Totals {
    columns: usize,
    time: Duration,
    footer: usize,
    tight: usize,
}

impl Totals {
    fn line(&self, name: &str) -> String {
        format!(
            "{name:<24} {:>4} {:>9.1} {:>9.1} {:>9.1}",
            self.columns,
            self.time.as_secs_f64() * 1e3,
            mib(self.footer),
            mib(self.tight),
        )
    }
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(support::hits);
    let (bytes, footer) = support::read(&path);
    let file = planned::open(&path).expect("a readable parquet file");
    println!(
        "{}: {} rows, {} columns, {} row groups; best of {RUNS}, {}-row batches; \
         reads of {} MiB, {WINDOW} in flight, excluded from memory",
        path.display(),
        footer.rows(),
        footer.leaves().len(),
        footer.row_groups().len(),
        support::BATCH_ROWS,
        READ_BYTES >> 20,
    );
    println!(
        "{:<28} {:>10} {:>9} {:>9} {:>9} {:>6}",
        "column", "type", "ms", "MiB", "tight", "drops"
    );
    let mut by_kind: BTreeMap<String, Totals> = BTreeMap::new();
    let mut all = Totals::default();
    for (leaf, spec) in file.plan.leaves.iter().enumerate() {
        let chunks: Vec<_> = file.chunks(leaf).collect();
        let sized = |sizing| {
            let budgets = support::budgets(&bytes, &footer, &[leaf], sizing);
            support::config(&footer, &[leaf], budgets, WINDOW)
        };
        let (config, tight) = (sized(Sizing::Footer), sized(Sizing::Tight));
        let fastest = time_scan(&bytes, &footer, &config);
        let footer_bytes = decode_bytes(bytes_for(&footer, &config).unwrap());
        let tight_bytes = decode_bytes(bytes_for(&footer, &tight).unwrap());
        let physical = format!("{:?}", footer.layout(leaf).unwrap().physical);
        println!(
            "{:<28} {:>10} {:>9.1} {:>9.1} {:>9.1} {:>6}",
            spec.name,
            physical,
            fastest.0.as_secs_f64() * 1e3,
            mib(footer_bytes),
            mib(tight_bytes),
            fastest.1.drops,
        );
        let dictionary = chunks.iter().any(|c| c.pages.dictionary.is_some());
        for totals in [
            by_kind.entry(kind(spec.physical, dictionary)).or_default(),
            &mut all,
        ] {
            totals.columns += 1;
            totals.time += fastest.0;
            totals.footer = totals.footer.max(footer_bytes);
            totals.tight = totals.tight.max(tight_bytes);
        }
    }
    println!();
    println!(
        "{:<24} {:>4} {:>9} {:>9} {:>9}",
        "type and encoding", "cols", "ms", "MiB", "tight"
    );
    for (kind, totals) in &by_kind {
        println!("{}", totals.line(kind));
    }
    println!("{}", all.line("all, column by column"));
    println!("(MiB columns: the most any one column took)");

    // Every column at once: one scanner, one budget, the batch rule across all of them.
    let columns: Vec<usize> = (0..footer.leaves().len()).collect();
    println!();
    println!("every column in one scan:");
    for (name, sizing) in [("footer", Sizing::Footer), ("tight", Sizing::Tight)] {
        let budgets = support::budgets(&bytes, &footer, &columns, sizing);
        let config = support::config(&footer, &columns, budgets, WINDOW);
        let (time, scanned) = time_scan(&bytes, &footer, &config);
        let memory = bytes_for(&footer, &config).unwrap();
        println!(
            "  {name:<7} {:>8.1} ms  {:>6.1} MiB decoding + {} MiB reads  \
             (pages {:.1}, dictionaries {:.1})  {} batches, {} reads, {} drops",
            time.as_secs_f64() * 1e3,
            mib(decode_bytes(memory)),
            mib(WINDOW * READ_BYTES),
            mib(budgets.0),
            mib(budgets.1),
            scanned.batches,
            scanned.reads,
            scanned.drops,
        );
    }
}
