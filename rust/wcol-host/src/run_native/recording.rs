//! Records a run on threads for the site's page on the scheduler (`site/walkthroughs/threads.ts`).
//! On the branch `record-threads` only, never merged: the engine keeps no such log.
//!
//! With `WCOL_RECORD=FILE`, the run appends a line for each thing the scheduler did: the time in
//! microseconds, the thread, what happened, the task, and a word more.

use std::cell::Cell;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

static BEGAN: LazyLock<Instant> = LazyLock::new(Instant::now);
static LOG: Mutex<String> = Mutex::new(String::new());
static THREADS: AtomicUsize = AtomicUsize::new(0);
static READERS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD: Cell<(char, usize)> = const { Cell::new(('?', 0)) };
}

/// This thread runs tasks (`w`) or does I/O (`r`): its number among its kind, from 1.
pub(super) fn thread(kind: char) {
    let count = if kind == 'w' { &THREADS } else { &READERS };
    THREAD.set((kind, count.fetch_add(1, Ordering::Relaxed) + 1));
}

pub(super) fn note(what: &str, at: usize, more: impl std::fmt::Display) {
    let micros = BEGAN.elapsed().as_nanos() as f64 / 1000.0;
    let (kind, number) = THREAD.get();
    let mut log = LOG.lock().unwrap();
    let _ = writeln!(log, "{micros:.1} {kind}{number} {what} {at} {more}");
}

pub(super) fn save() {
    if let Ok(path) = std::env::var("WCOL_RECORD") {
        std::fs::write(path, &*LOG.lock().unwrap()).expect("write the recording");
    }
}
