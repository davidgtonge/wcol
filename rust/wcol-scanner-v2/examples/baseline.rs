//! The baseline scanner v2 is measured against: the current engine scanner decoding every
//! column of a file from memory, a column chunk at a time, into reused buffers. Prints each
//! column's throughput and peak allocation, then totals by physical type and encoding.
//!
//! ```text
//! cargo run --release --example baseline --config 'profile.release.lto="fat"' \
//!     --config 'profile.release.codegen-units=1' [-- file.parquet]
//! ```
//!
//! The file defaults to the repository's `data/hits_subset_500k.parquet`. I/O is excluded:
//! the whole file is read before timing starts.

// The v2 column types serve the page tests.
#[allow(dead_code)]
#[path = "../tests/oracle/engine.rs"]
mod engine;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

struct Tracking;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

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

const BATCH_ROWS: usize = 32_768;
const RUNS: usize = 3;

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn physical(code: i32) -> &'static str {
    match code {
        0 => "boolean",
        1 => "int32",
        2 => "int64",
        3 => "int96",
        4 => "float",
        5 => "double",
        6 => "byte_array",
        7 => "fixed_len",
        _ => "?",
    }
}

#[derive(Default)]
struct Totals {
    columns: usize,
    rows: u64,
    compressed: u64,
    uncompressed: u64,
    time: Duration,
}

impl Totals {
    fn add(&mut self, rows: u64, compressed: u64, uncompressed: u64, time: Duration) {
        self.columns += 1;
        self.rows += rows;
        self.compressed += compressed;
        self.uncompressed += uncompressed;
        self.time += time;
    }

    fn line(&self, name: &str) -> String {
        let secs = self.time.as_secs_f64();
        format!(
            "{name:<28} {:>4} {:>9.1} {:>9.1} {:>9.1} {:>8.1} {:>8.0}",
            self.columns,
            mib(self.compressed),
            mib(self.uncompressed),
            secs * 1e3,
            self.rows as f64 / secs / 1e6,
            mib(self.uncompressed) / secs,
        )
    }
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
        });
    let file = engine::open(&path).expect("a readable parquet file");
    println!(
        "{}: {} rows, {} columns, {} row groups; best of {RUNS} runs, {BATCH_ROWS}-row batches",
        path.display(),
        file.plan.rows,
        file.plan.leaves.len(),
        file.chunks(0).count()
    );
    println!(
        "{:<28} {:>9} {:>4} {:>6} {:>8} {:>8} {:>8} {:>7} {:>8} {:>9}",
        "column",
        "type",
        "dict",
        "codec",
        "comp MiB",
        "raw MiB",
        "ms",
        "Mrows/s",
        "raw MB/s",
        "peak MiB"
    );
    let mut by_kind: BTreeMap<String, Totals> = BTreeMap::new();
    let mut all = Totals::default();
    let mut batch = engine::Batch::default();
    for (leaf, spec) in file.plan.leaves.iter().enumerate() {
        let chunks: Vec<_> = file.chunks(leaf).collect();
        let dict = chunks.iter().any(|c| c.has_dictionary);
        let compressed: u64 = chunks.iter().map(|c| c.compressed_size).sum();
        let uncompressed: u64 = chunks.iter().map(|c| c.uncompressed_size).sum();
        let rows: u64 = chunks.iter().map(|c| c.rows as u64).sum();
        let mut best = Duration::MAX;
        let mut peak = 0;
        for _ in 0..RUNS {
            let base = LIVE.load(Relaxed);
            PEAK.store(base, Relaxed);
            let start = Instant::now();
            for chunk in &chunks {
                engine::decode_chunk(
                    spec,
                    chunk,
                    file.chunk_bytes(chunk),
                    BATCH_ROWS,
                    &mut batch,
                    |b| {
                        black_box(b.nulls.len());
                    },
                )
                .expect("the engine decodes every column");
            }
            best = best.min(start.elapsed());
            peak = peak.max(PEAK.load(Relaxed) - base);
        }
        let secs = best.as_secs_f64();
        println!(
            "{:<28} {:>9} {:>4} {:>6} {:>8.1} {:>8.1} {:>8.1} {:>7.1} {:>8.0} {:>9.1}",
            spec.name,
            physical(spec.physical),
            if dict { "yes" } else { "no" },
            chunks.first().map_or(0, |c| c.codec),
            mib(compressed),
            mib(uncompressed),
            secs * 1e3,
            rows as f64 / secs / 1e6,
            mib(uncompressed) / secs,
            mib(peak as u64),
        );
        let kind = format!(
            "{} {}",
            physical(spec.physical),
            if dict { "dictionary" } else { "plain" }
        );
        by_kind
            .entry(kind)
            .or_default()
            .add(rows, compressed, uncompressed, best);
        all.add(rows, compressed, uncompressed, best);
    }
    println!();
    println!(
        "{:<28} {:>4} {:>9} {:>9} {:>9} {:>8} {:>8}",
        "type and encoding", "cols", "comp MiB", "raw MiB", "ms", "Mrows/s", "raw MB/s"
    );
    for (kind, totals) in &by_kind {
        println!("{}", totals.line(kind));
    }
    println!("{}", all.line("all columns"));
}
