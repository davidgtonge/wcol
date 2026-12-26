//! What a query holds while the reader of its record batches does not read, and once it is gone.
//! Built with the counting allocator (`alloc-track-native`), whose counts are the process's: so
//! this is one test.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use wcol::arrow::RecordBatches;
use wcol::query::{Limits, Query, Table, Tables};
use wcol_host::alloc_track::{reset_peak, snapshot};
use wcol_host::run_native::Threads;

const MIB: usize = 1 << 20;
const MEMORY: usize = 192 * MIB;

/// `sql` over a million rows of `hits`, within [`MEMORY`], until `stop` is set.
fn query(sql: &str, stop: &Arc<AtomicBool>) -> RecordBatches {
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
    query
        .record_batches(Threads::new(4), Arc::clone(stop))
        .unwrap()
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

#[test]
fn a_query_holds_its_memory_while_unread_and_nothing_once_dropped() {
    let (none, live) = (held(), snapshot().live_bytes);
    reset_peak();
    let mut answer = query(
        "SELECT WatchID, URL, Referer, Title FROM hits",
        &Arc::default(),
    );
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
    println!("{read} MiB read, {at_most} held at most, {unread} while unread");
    assert_eq!(rows, 1_000_000);
    assert!(bytes > 2 * peak);
    // The reader's batch, the four that wait for it, and one in each scan's hands.
    assert!(peak < MEMORY + 7 * most);
    assert_gone(none);

    // Dropped as it waits for its reader; as it writes temporary files; and cancelled there.
    let spilling = "SELECT WatchID, URL, COUNT(*) AS c FROM hits GROUP BY WatchID, URL";
    let mut answer = query("SELECT URL FROM hits", &Arc::default());
    answer.next().unwrap().unwrap();
    drop(answer);
    assert_gone(none);

    for cancel in [false, true] {
        let stop = Arc::new(AtomicBool::new(false));
        let mut answer = query(spilling, &stop);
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
