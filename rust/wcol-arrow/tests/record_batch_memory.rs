//! What a query holds while the reader of its record batches does not read, and once it is gone.
//! Built with the counting allocator (`alloc-track-native`), whose counts are the process's: so
//! this is one test.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use wcol::query::{Limits, Query, Table, Tables};
use wcol::Threads;
use wcol_arrow::{record_batches, RecordBatches};
use wcol_host::alloc_track::{reset_peak, snapshot};

const MIB: usize = 1 << 20;
const MEMORY: usize = 192 * MIB;

/// `sql` over a million rows of `hits` by two scans on `threads`, within [`MEMORY`], until `stop`
/// is set.
fn query(sql: &str, threads: usize, stop: &Arc<AtomicBool>) -> RecordBatches {
    let hits = "../../data/hits_subset_500k.parquet";
    let hits = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(hits);
    let table = Table {
        name: "hits".into(),
        files: vec![hits; 2],
        types: Vec::new(),
        uncut: false,
    };
    let limits = Limits {
        scans: 2,
        memory: MEMORY as u64,
    };
    let query = Query {
        tables: Arc::new(Tables::open(vec![table]).unwrap()),
        sql: sql.into(),
        limits,
    };
    record_batches(query, Threads::new(threads), Arc::clone(stop)).unwrap()
}

/// This process's open files, and on Linux its threads.
fn held() -> [usize; 2] {
    ["/dev/fd", "/proc/self/task"].map(|dir| std::fs::read_dir(dir).map_or(0, Iterator::count))
}

/// Nothing is held past `none`. Linux lists a thread for a moment after it is joined.
fn assert_gone(none: [usize; 2]) {
    assert_eq!(held()[0], none[0], "open files");
    until("without its threads", || held() == none);
}

/// Wait for `done`.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let since = Instant::now();
    while !done() {
        assert!(since.elapsed() < Duration::from_secs(60), "never {what}");
        sleep(Duration::from_millis(1));
    }
}

/// Run `sql` on `threads`, and read none of it until it rests, then all: it never holds more than
/// its memory and the one batch that its reader does.
fn holds_its_memory(sql: &str, threads: usize) {
    let live = snapshot().live_bytes;
    reset_peak();
    let mut answer = query(sql, threads, &Arc::default());
    let first = answer.next().unwrap().unwrap();
    // Nobody reads: it comes to rest, no thread allocating.
    until("at rest", || {
        let before = snapshot().allocations;
        sleep(Duration::from_secs(1));
        snapshot().allocations == before
    });
    let waiting = snapshot().live_bytes - live;
    let (mut rows, mut bytes, mut most) = (0, 0, 0);
    for batch in [Ok(first)].into_iter().chain(answer) {
        let batch = batch.unwrap();
        rows += batch.num_rows();
        bytes += batch.get_array_memory_size();
        most = most.max(batch.get_array_memory_size());
    }
    let peak = snapshot().peak_bytes - live;
    let [read, at_most, unread] = [bytes, peak, waiting].map(|bytes| bytes / MIB);
    println!("{read} MiB read, {at_most} held at most, {unread} while unread: {sql}");
    assert_eq!(rows, 1_000_000);
    assert!(bytes > 2 * peak);
    assert!(peak < MEMORY + most);
}

#[test]
fn a_query_holds_its_memory_while_unread_and_nothing_once_dropped() {
    let (none, live) = (held(), snapshot().live_bytes);
    // On as many threads as may be: its two scans alone hand batches over.
    for threads in [4, 16] {
        holds_its_memory("SELECT WatchID, URL, Referer, Title FROM hits", threads);
        assert_gone(none);
    }

    // Dropped as it waits for its reader; as it writes temporary files; and cancelled there.
    let spilling = "SELECT WatchID, URL, COUNT(*) AS c FROM hits GROUP BY WatchID, URL";
    let mut answer = query("SELECT URL FROM hits", 4, &Arc::default());
    answer.next().unwrap().unwrap();
    drop(answer);
    assert_gone(none);

    for cancel in [false, true] {
        let stop = Arc::new(AtomicBool::new(false));
        let mut answer = query(spilling, 4, &stop);
        // Two files of the table, and one that has no name.
        until("spilling", || held()[0] > none[0] + 2);
        if cancel {
            stop.store(true, Ordering::Relaxed);
            assert!(answer.next().unwrap().is_err());
        } else {
            drop(answer);
        }
        assert_gone(none);
    }
    until("freed", || snapshot().live_bytes < live + MIB);
}
