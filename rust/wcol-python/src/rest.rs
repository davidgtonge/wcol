//! The memory that queries have freed.

use std::process;
use std::sync::{Mutex, PoisonError};
use std::thread::{sleep, Builder};
use std::time::{Duration, Instant};

use wcol::alloc_track;

/// How long after the last query its memory goes back.
const REST: Duration = Duration::from_secs(1);

/// When the last query ended, while a thread of the process named waits to give its memory back.
/// A forked process has a copy of this and not the thread, so it needs one of its own.
static ENDED: Mutex<Option<(u32, Instant)>> = Mutex::new(None);

/// A query has ended: give the system back what queries have freed, once none has ended for
/// [`REST`]. The allocator keeps it until then, hundreds of MiB of it: without it a short query
/// takes twice as long.
pub fn rest() {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    let here = process::id();
    let waited = ended.replace((here, Instant::now()));
    if waited.is_some_and(|(process, _)| process == here) {
        return;
    }
    let waiting = Builder::new().name("wcol rest".into()).spawn(|| {
        alloc_track::init_thread();
        while let Some(left) = left() {
            sleep(left);
        }
        alloc_track::give_back_freed();
    });
    // With no thread to be had it stays until a later query ends.
    if waiting.is_err() {
        *ended = None;
    }
}

/// How long there is still to wait: `None` once that is over.
fn left() -> Option<Duration> {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    let left = ended.and_then(|(_, at)| REST.checked_sub(at.elapsed()));
    if left.is_none() {
        *ended = None;
    }
    left
}
