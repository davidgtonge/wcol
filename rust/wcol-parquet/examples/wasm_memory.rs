//! The scanner's memory, as Wasm or natively. For every test file and the hits subset, every
//! column alone and all of them at once, budgets sized from the footer: `new` allocates exactly
//! `bytes_for` and a scan allocates nothing. As Wasm, it also reports how far the linear memory
//! grew for each file's scan of every column, against `bytes_for`: past what earlier files
//! left, so a scan that reuses memory they freed grows it less, or not at all.
//!
//! It uses only `support`, so it builds for Wasm, where the integration tests cannot.
//!
//! ```text
//! cargo +stable build --release --example wasm_memory --target wasm32-wasip1
//! wasmtime --dir=<repository root> target/wasm32-wasip1/release/examples/wasm_memory.wasm
//! cargo run --release --example wasm_memory
//! ```

#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use support::{mib, Sizing, WINDOW};
use wcol_parquet::{bytes_for, Fusion, Scanner};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`; the counters only observe it"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Relaxed);
        ALLOCATIONS.fetch_add(1, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The linear memory's size, as Wasm.
fn memory() -> Option<usize> {
    #[cfg(target_arch = "wasm32")]
    return Some(core::arch::wasm32::memory_size(0) * 65_536);
    #[cfg(not(target_arch = "wasm32"))]
    None
}

/// Scan `columns` of the file, checking its allocations; its `bytes_for`.
fn check(bytes: &[u8], footer: &wcol_parquet::footer::Footer, columns: &[usize]) -> usize {
    let budgets = support::budgets(bytes, footer, columns, Sizing::Footer);
    let config = support::config(footer, columns, budgets, WINDOW);
    let expected = bytes_for(footer, &config).unwrap();
    let (footer, row_groups) = (footer.clone(), footer.row_groups().len());
    let before = LIVE.load(Relaxed);
    let mut scanner = Scanner::new(footer, config, Fusion::default()).unwrap();
    assert_eq!(
        LIVE.load(Relaxed) - before,
        expected,
        "new allocates bytes_for"
    );
    let allocations = ALLOCATIONS.load(Relaxed);
    let scanned = support::scan(bytes, &mut scanner, row_groups, |_| {}).unwrap();
    assert_eq!(
        ALLOCATIONS.load(Relaxed),
        allocations,
        "a scan allocates nothing"
    );
    assert!(scanned.batches > 0 || scanned.rows == 0);
    expected
}

fn main() {
    let mut paths = support::fixtures();
    paths.push(support::hits());
    println!(
        "{:<36} {:>7} {:>9} {:>10} {:>10}",
        "file", "columns", "bytes_for", "grown", "grown/for"
    );
    for path in &paths {
        let (bytes, footer) = support::read(Path::new(path));
        let all: Vec<usize> = (0..footer.leaves().len()).collect();
        let start = memory();
        let expected = check(&bytes, &footer, &all);
        let grown = start.zip(memory()).map(|(start, end)| end - start);
        for c in &all {
            check(&bytes, &footer, &[*c]);
        }
        let name = path.file_name().unwrap().to_string_lossy();
        let (grown, ratio) = match grown {
            Some(grown) => (
                format!("{:.1} MiB", mib(grown)),
                format!("{:.2}", grown as f64 / expected as f64),
            ),
            None => ("native".into(), "-".into()),
        };
        println!(
            "{name:<36} {:>7} {:>5.1} MiB {grown:>10} {ratio:>10}",
            all.len(),
            mib(expected),
        );
    }
    println!("every scan allocated exactly bytes_for when built, and nothing as it ran");
}
